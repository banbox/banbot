package ormtest

import (
	"context"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	KlineLockHelperRoot  = "BANBOT_TEST_KLINE_LOCK_ROOT"
	KlineLockHelperTF    = "BANBOT_TEST_KLINE_LOCK_TF"
	KlineLockHelperWant  = "BANBOT_TEST_KLINE_LOCK_WANT"
	KlineLockHelperCrash = "BANBOT_TEST_KLINE_LOCK_CRASH"
)

type InsKlineExecStub struct {
	RepairDBStub
	Tag pgconn.CommandTag
}

func (s *InsKlineExecStub) Exec(_ context.Context, sql string, _ ...interface{}) (pgconn.CommandTag, error) {
	s.ExecSQL = append(s.ExecSQL, sql)
	return s.Tag, s.ExecErr
}
