package ormtest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type ListDateExchange struct {
	banexg.BanExchange
	InfoX   *banexg.ExgInfo
	Calls   atomic.Int32
	Started chan struct{}
	Release <-chan struct{}
	once    sync.Once
}

func (e *ListDateExchange) Info() *banexg.ExgInfo { return e.InfoX }

func (e *ListDateExchange) HasApi(string, string) bool { return true }

func (e *ListDateExchange) FetchOHLCV(string, string, int64, int, map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	e.Calls.Add(1)
	if e.Started != nil {
		e.once.Do(func() { close(e.Started) })
	}
	if e.Release != nil {
		<-e.Release
	}
	return []*banexg.Kline{{Time: 123_000}}, nil
}

type SetAggRulesDBStub struct {
	Item  *orm.Instrument
	Execs atomic.Int32
}

func (s *SetAggRulesDBStub) Exec(_ context.Context, _ string, _ ...interface{}) (pgconn.CommandTag, error) {
	s.Execs.Add(1)
	return pgconn.NewCommandTag("UPDATE 1"), nil
}

func (s *SetAggRulesDBStub) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	panic("unexpected Query call")
}

func (s *SetAggRulesDBStub) QueryRow(_ context.Context, sql string, _ ...interface{}) pgx.Row {
	if row, ok := MetadataTestQueryRow(sql); ok {
		return row
	}
	if strings.Contains(sql, "LATEST BY sid") || strings.HasSuffix(sql, "FROM instrument WHERE sid = $1") {
		return InstrumentFakeRow(s.Item)
	}
	if strings.Contains(sql, "SELECT max(ts)") {
		return symbolStateRowStub{scan: func(dest ...interface{}) error {
			maxTS := time.Now().UTC().Add(time.Second)
			*dest[0].(**time.Time) = &maxTS
			return nil
		}}
	}
	panic("unexpected QueryRow call: " + sql)
}

func (s *SetAggRulesDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

type symbolStateRowStub struct {
	scan func(dest ...interface{}) error
}

func (r symbolStateRowStub) Scan(dest ...interface{}) error {
	return r.scan(dest...)
}

type SidAllocDBStub struct {
	Mu         sync.Mutex
	MaxID      int32
	Ids        []int32
	Items      map[int32]orm.Instrument
	Identities map[string]int32
	HideMax    bool
	MaxErr     error
	QueryDelay time.Duration
	ExecDelay  time.Duration
}

func (s *SidAllocDBStub) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	if !strings.Contains(sql, "INSERT INTO instrument_q (") {
		return pgconn.CommandTag{}, errors.New("unexpected Exec: " + sql)
	}
	if s.ExecDelay > 0 {
		time.Sleep(s.ExecDelay)
	}
	item := *InstrumentFromArgs(args)
	sid := item.ID
	s.Mu.Lock()
	if s.Items == nil {
		s.Items = make(map[int32]orm.Instrument)
	}
	s.Ids = append(s.Ids, sid)
	s.Items[sid] = item
	if sid > s.MaxID {
		s.MaxID = sid
	}
	s.Mu.Unlock()
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

func (s *SidAllocDBStub) Query(context.Context, string, ...interface{}) (pgx.Rows, error) {
	panic("unexpected Query call")
}

func (s *SidAllocDBStub) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	if row, ok := MetadataTestQueryRow(sql); ok {
		return row
	}
	if s.QueryDelay > 0 {
		time.Sleep(s.QueryDelay)
	}
	if strings.Contains(sql, "SELECT max(sid) FROM instrument") {
		if s.MaxErr != nil {
			return sidAllocRowStub{err: s.MaxErr}
		}
		s.Mu.Lock()
		maxID := s.MaxID
		s.Mu.Unlock()
		if s.HideMax {
			return sidAllocRowStub{maxID: nil}
		}
		return sidAllocRowStub{maxID: &maxID}
	}
	if strings.Contains(sql, "INSERT INTO instrument (") {
		item := *InstrumentFromArgs(args)
		sid := item.ID
		key := orm.InstrumentKey(item.Scope, item.Symbol)
		s.Mu.Lock()
		if s.Items == nil {
			s.Items = make(map[int32]orm.Instrument)
		}
		if s.Identities == nil {
			s.Identities = make(map[string]int32)
		}
		if storedID, ok := s.Identities[key]; ok {
			item = s.Items[storedID]
		} else {
			s.Ids = append(s.Ids, sid)
			s.Items[sid] = item
			s.Identities[key] = sid
			if sid > s.MaxID {
				s.MaxID = sid
			}
		}
		s.Mu.Unlock()
		return sidAllocRowStub{item: &item}
	}
	if strings.Contains(sql, "LATEST BY sid") {
		s.Mu.Lock()
		var item orm.Instrument
		ok := false
		if sid, bySID := args[0].(int32); bySID {
			item, ok = s.Items[sid]
		} else {
			// canonical lookup by (scope, symbol)
			for _, cur := range s.Items {
				if cur.Scope == args[0].(string) && cur.Symbol == args[1].(string) && (!ok || cur.ID < item.ID) {
					item, ok = cur, true
				}
			}
		}
		s.Mu.Unlock()
		if !ok {
			return sidAllocRowStub{err: pgx.ErrNoRows}
		}
		return sidAllocRowStub{item: &item}
	}
	panic("unexpected QueryRow call: " + sql)
}

func (s *SidAllocDBStub) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

type sidAllocRowStub struct {
	maxID *int32
	item  *orm.Instrument
	err   error
}

func (r sidAllocRowStub) Scan(dest ...interface{}) error {
	if r.err != nil {
		return r.err
	}
	if r.item == nil {
		*dest[0].(**int32) = r.maxID
		return nil
	}
	return fakeScan(dest, InstrumentRowValues(r.item))
}
