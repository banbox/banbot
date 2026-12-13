package source

import (
	"context"

	"time"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm"
)

// historyPollSource is the slice of a history-backed data source that live polling needs.
type historyPollSource interface {
	AllowHistoryDownload() bool
	runtimeEnv() Env
	resolveTimeFrame(sub *orm.Subscription) (string, int64, error)
	FetchHistory(ctx context.Context, sub *orm.Subscription, startMS, endMS int64) ([]*orm.DataRecord, error)
}

// subscribeLiveByPolling emulates a live feed for sources that only expose history: every interval it fetches
// rows newer than the last emitted EndMS per subscription and emits them to sink. defaultTFMS seeds the first
// window when the subscription timeframe cannot be resolved.
func subscribeLiveByPolling(ctx context.Context, s historyPollSource, subs []*orm.Subscription, sink DataSink, interval time.Duration, defaultTFMS int64) error {
	if len(subs) == 0 || sink == nil {
		return nil
	}
	cloned := make([]*orm.Subscription, 0, len(subs))
	for _, sub := range subs {
		if sub == nil || sub.Ins == nil {
			continue
		}
		cp := *sub
		cloned = append(cloned, &cp)
	}
	if len(cloned) == 0 {
		return nil
	}
	nowMS := time.Now().UTC().UnixMilli()
	if ms := envNowMS(s.runtimeEnv()); ms > 0 {
		nowMS = ms
	}
	lastEndByKey := make(map[string]int64, len(cloned))
	for _, sub := range cloned {
		_, tfMS, err := s.resolveTimeFrame(sub)
		if err != nil || tfMS <= 0 {
			tfMS = defaultTFMS
		}
		lastEndByKey[sub.Key().String()] = nowMS - tfMS
	}
	goroutine.Go(ctx, "source.subscribeLiveByPolling", func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case tick := <-ticker.C:
				if !s.AllowHistoryDownload() {
					continue
				}
				curMS := tick.UTC().UnixMilli()
				if ms := envNowMS(s.runtimeEnv()); ms > 0 {
					curMS = ms
				}
				for _, sub := range cloned {
					if ctx.Err() != nil {
						return
					}
					key := sub.Key().String()
					sinceMS := lastEndByKey[key]
					rows, err := s.FetchHistory(ctx, sub, sinceMS, curMS)
					if err != nil || len(rows) == 0 {
						continue
					}
					fresh := make([]*orm.DataRecord, 0, len(rows))
					for _, row := range rows {
						if row != nil && row.EndMS > sinceMS {
							fresh = append(fresh, row)
							if row.EndMS > lastEndByKey[key] {
								lastEndByKey[key] = row.EndMS
							}
						}
					}
					if len(fresh) > 0 {
						_ = sink.Emit(sub, fresh)
					}
				}
			}
		}
	})
	return nil
}
