package ormtest

import (
	"context"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type BeginDelegatingDB struct{}

func (BeginDelegatingDB) Exec(context.Context, string, ...interface{}) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (BeginDelegatingDB) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	return nil, nil
}

func (BeginDelegatingDB) QueryRow(context.Context, string, ...interface{}) pgx.Row {
	return nil
}

func (BeginDelegatingDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

func (BeginDelegatingDB) Begin(context.Context) (pgx.Tx, error) {
	return nil, context.Canceled
}

type MarketLoadArgsExchange struct {
	banexg.BanExchange
	InfoX           *banexg.ExgInfo
	Contract        bool
	Markets         banexg.MarketMap
	LoadCalls       int
	LoadParams      map[string]interface{}
	SymbolLoadCalls int
	Symbols         []string
}

func (e *MarketLoadArgsExchange) Info() *banexg.ExgInfo { return e.InfoX }

func (e *MarketLoadArgsExchange) IsContract(string) bool { return e.Contract }

func (e *MarketLoadArgsExchange) LoadMarkets(_ bool, params map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	e.LoadCalls++
	e.LoadParams = params
	return e.Markets, nil
}

func (e *MarketLoadArgsExchange) LoadMarketsForSymbols(_ bool, symbols []string) (banexg.MarketMap, *errs.Error) {
	e.SymbolLoadCalls++
	e.Symbols = append([]string(nil), symbols...)
	return e.Markets, nil
}

type MarketLoadNoSymbolCapabilityExchange struct {
	banexg.BanExchange
	InfoX    *banexg.ExgInfo
	Contract bool
	markets  banexg.MarketMap
	Loads    int
}

func (e *MarketLoadNoSymbolCapabilityExchange) Info() *banexg.ExgInfo { return e.InfoX }

func (e *MarketLoadNoSymbolCapabilityExchange) IsContract(string) bool { return e.Contract }

func (e *MarketLoadNoSymbolCapabilityExchange) LoadMarkets(bool, map[string]interface{}) (banexg.MarketMap, *errs.Error) {
	e.Loads++
	return e.markets, nil
}
