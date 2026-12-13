package ormtest

import (
	"context"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

type archiveTestCall struct {
	StartMS int64
	EndMS   int64
}

type ArchiveTestExchange struct {
	banexg.BanExchange
	InfoX        *banexg.ExgInfo
	ArchiveCalls []archiveTestCall
	ApiCalls     []archiveTestCall
	AfterAPICall func()
}

func (e *ArchiveTestExchange) Info() *banexg.ExgInfo { return e.InfoX }

func (e *ArchiveTestExchange) FetchOHLCVArchive(_ context.Context, _ string, _ string, startMS, endMS int64) ([]*banexg.Kline, bool, *errs.Error) {
	e.ArchiveCalls = append(e.ArchiveCalls, archiveTestCall{StartMS: startMS, EndMS: endMS})
	return []*banexg.Kline{{Time: startMS}}, true, nil
}

func (e *ArchiveTestExchange) FetchOHLCV(_ string, timeframe string, since int64, limit int, _ map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	e.ApiCalls = append(e.ApiCalls, archiveTestCall{StartMS: since})
	if e.AfterAPICall != nil {
		e.AfterAPICall()
	}
	tfMS := int64(utils2.TFToSecs(timeframe)) * 1000
	if limit <= 0 {
		limit = 1
	}
	return []*banexg.Kline{{Time: since + int64(limit-1)*tfMS}}, nil
}
