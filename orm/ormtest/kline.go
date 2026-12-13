package ormtest

import (
	"context"
	"errors"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type KlineSyncTestDB struct {
	Queries int
}

func (db *KlineSyncTestDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (db *KlineSyncTestDB) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	db.Queries++
	return nil, errors.New("query rejected")
}

func (*KlineSyncTestDB) QueryRow(context.Context, string, ...interface{}) pgx.Row { return nil }

func (*KlineSyncTestDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

type KlineSyncFactoryExchange struct {
	banexg.BanExchange
}

type AdjustmentUnavailableExchange struct {
	banexg.BanExchange
	InfoX *banexg.ExgInfo
}

func (e *AdjustmentUnavailableExchange) Info() *banexg.ExgInfo { return e.InfoX }

type AdjustmentProviderExchange struct {
	banexg.BanExchange
	InfoX  *banexg.ExgInfo
	Called bool
}

func (e *AdjustmentProviderExchange) Info() *banexg.ExgInfo { return e.InfoX }

func (e *AdjustmentProviderExchange) CalcAdjFactors(AdjFactorOptions) *errs.Error {
	e.Called = true
	return nil
}

// AdjFactorOptions are the inputs of an adjustment-factor calculation: OutPath is the output directory.
type AdjFactorOptions struct {
	OutPath string
}
