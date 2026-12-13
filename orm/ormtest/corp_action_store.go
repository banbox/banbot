package ormtest

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

const AdjTestDay = int64(86_400_000)

func AdjTestActions(sid int32) []*orm.CorpAction {
	return []*orm.CorpAction{
		{Sid: sid, ExMS: 10 * AdjTestDay, Type: orm.CorpDividend, Cash: 0.35, Currency: "CNY", PayMS: 12 * AdjTestDay},
		{Sid: sid, ExMS: 10 * AdjTestDay, Type: orm.CorpSplit, Ratio: 1.5},
		{Sid: sid, ExMS: 30 * AdjTestDay, Type: orm.CorpRights, Ratio: 0.3, Cash: 8.2, Currency: "CNY", PayMS: 31 * AdjTestDay},
	}
}

func RequireAdjErr(t *testing.T, err *errs.Error, code int, text string) {
	t.Helper()
	if err == nil || err.Code != code || !strings.Contains(err.Short(), text) {
		t.Fatalf("error = %v, want code %d containing %q", err, code, text)
	}
}
