package live

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/utils"
)

// LiveWarmupSink consumes verified startup history before any live emission.
// Warmup must advance history state without admitting historical targets.
type LiveWarmupSink interface {
	Warmup(*orm.Subscription, []*orm.DataRecord) error
}

// LiveWarmupReadySink validates the complete consumer state after all side
// sources and kline feeders have finished historical startup callbacks.
type LiveWarmupReadySink interface{ WarmupReady(anchorMS int64) error }

func (s *SubscriptionInstallation) warmupReady(anchorMS int64) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if ready, ok := s.sink.(LiveWarmupReadySink); ok {
		return ready.WarmupReady(anchorMS)
	}
	return nil
}

// Sources may change metadata while preparing handles or reading history.
// Optional failed groups remain degraded; required identities must still match.
func (s *SubscriptionInstallation) validateSources(plan *source.SubscriptionPlan) error {
	for _, stream := range plan.Streams() {
		name := stream.Subscription.Source
		if name == orm.SeriesSourceKline {
			continue
		}
		group := s.groups[name]
		s.mu.Lock()
		disabled := group.disabled
		s.mu.Unlock()
		if disabled {
			continue
		}
		version, schema, err := source.SourcePlanIdentity(plan.Catalog().GetDataSource(name))
		if err == nil && (version != stream.SourceVersion || schema != stream.SchemaHash) {
			err = fmt.Errorf("source %s changed after plan compilation", name)
		}
		if err != nil {
			if group.required {
				return err
			}
			s.reportGroup(group, err)
		}
	}
	return s.ctx.Err()
}

func warmupLive(p *source.SubscriptionPlan, installation *SubscriptionInstallation) error {
	for _, stream := range p.Streams() {
		sub := stream.Subscription
		if sub.Source == orm.SeriesSourceKline || sub.WarmupNum == 0 {
			continue
		}
		group := installation.groups[sub.Source]
		installation.mu.Lock()
		disabled := group.disabled
		installation.mu.Unlock()
		if disabled {
			continue
		}
		rows, readErr, err := readWarmup(group.ctx, p, stream, p.Options().AnchorMS)
		if err != nil {
			return err
		}
		err = readErr
		if err == nil {
			err = installation.deliverWarmup(stream, rows)
			if err != nil {
				// rows may be half applied: warming again would replay them
				group.restart = nil
			}
		}
		if err != nil {
			err = fmt.Errorf("source %s warmup: %w", sub.Source, err)
			if readErr != nil && group.restart != nil {
				group.restart.warm = installation.rewarm(p, sub.Source)
			}
			installation.reportGroup(group, err)
			if group.required {
				return err
			}
			_ = group.join()
		}
	}
	return installation.ctx.Err()
}

// readWarmup reads and verifies the history one stream warms from, up to anchorMS. readErr is a failed or
// incomplete read, which may succeed later; err is a subscription no read can serve.
func readWarmup(ctx context.Context, p *source.SubscriptionPlan, stream source.PlannedStream, anchorMS int64) (rows []*orm.DataRecord, readErr, err error) {
	sub := stream.Subscription
	// Live clocks need not be on a bar boundary. Fetch the full closed
	// observations preceding that boundary, not a partial first interval.
	historyEnd := anchorMS
	if sub.Frequency == orm.FrequencyBar {
		seconds, tfErr := utils.TFToSecSafe(sub.TimeFrame)
		step := int64(seconds) * 1000
		if tfErr != nil || step <= 0 {
			return nil, nil, fmt.Errorf("invalid warmup timeframe %q for %s", sub.TimeFrame, sub.Source)
		}
		stream.WarmupStartMS = anchorMS/step*step - int64(sub.WarmupNum)*step
		historyEnd = anchorMS / step * step
	}
	readCtx := orm.WithSeriesReadByteLimit(ctx, p.Options().PageBytes)
	readErr = source.ReadSourceHistory(readCtx, p.Catalog().GetDataSource(sub.Source), &sub, stream.WarmupStartMS, historyEnd, p.Options().PageRows, func(page []*orm.DataRecord) error {
		page = slices.Clone(page)
		for _, row := range page {
			if row == nil || row.Sid != sub.Ins.ID || row.TimeMS < stream.WarmupStartMS || row.TimeMS >= historyEnd || row.EndMS > anchorMS || !row.Closed {
				return fmt.Errorf("unavailable, foreign or unclosed historical observation")
			}
		}
		sort.SliceStable(page, func(i, j int) bool { return page[i].TimeMS < page[j].TimeMS })
		if len(page) >= sub.WarmupNum {
			rows = cloneStartupRows(page[len(page)-sub.WarmupNum:])
		} else {
			rows = append(rows, cloneStartupRows(page)...)
			if len(rows) > sub.WarmupNum {
				rows = slices.Clone(rows[len(rows)-sub.WarmupNum:])
			}
		}
		return nil
	})
	if readErr == nil {
		rows, readErr = verifiedLiveWarmup(stream, rows, anchorMS)
	}
	return rows, readErr, nil
}

func (s *SubscriptionInstallation) deliverWarmup(stream source.PlannedStream, rows []*orm.DataRecord) error {
	sub := stream.Subscription
	warmer, ok := s.sink.(LiveWarmupSink)
	if !ok {
		return fmt.Errorf("source %s requires a historical warmup sink", sub.Source)
	}
	return warmer.Warmup(&sub, cloneStartupRows(rows))
}

// rewarm warms every stream of one source up to the present, for a subscription made after the start-up warm-up
// read failed. Nothing is delivered unless every read succeeded; final says the failure must not be tried again.
func (s *SubscriptionInstallation) rewarm(p *source.SubscriptionPlan, name string) func(context.Context) (final bool, err error) {
	planned := time.Now()
	return func(ctx context.Context) (bool, error) {
		anchor := p.Options().AnchorMS + time.Since(planned).Milliseconds()
		var streams []source.PlannedStream
		var history [][]*orm.DataRecord
		for _, stream := range p.Streams() {
			if stream.Subscription.Source != name || stream.Subscription.WarmupNum == 0 {
				continue
			}
			rows, readErr, err := readWarmup(ctx, p, stream, anchor)
			if err != nil {
				return true, err
			}
			if readErr != nil {
				return false, fmt.Errorf("source %s warmup: %w", name, readErr)
			}
			streams, history = append(streams, stream), append(history, rows)
		}
		for i, stream := range streams {
			if err := s.deliverWarmup(stream, history[i]); err != nil {
				return true, fmt.Errorf("source %s warmup: %w", name, err)
			}
		}
		return false, nil
	}
}

func verifiedLiveWarmup(stream source.PlannedStream, rows []*orm.DataRecord, anchor int64) ([]*orm.DataRecord, error) {
	sub := stream.Subscription
	rows = slices.Clone(rows)
	for _, row := range rows {
		if row == nil || row.Sid != sub.Ins.ID || row.TimeMS < stream.WarmupStartMS || row.TimeMS >= anchor || row.EndMS > anchor || !row.Closed {
			return nil, fmt.Errorf("unavailable, foreign or unclosed historical observation")
		}
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].TimeMS < rows[j].TimeMS })
	for i := 1; i < len(rows); i++ {
		if rows[i].TimeMS == rows[i-1].TimeMS {
			return nil, fmt.Errorf("duplicate historical observation requires reconciliation")
		}
	}
	if len(rows) < sub.WarmupNum {
		return nil, fmt.Errorf("history incomplete: got %d observations, need %d", len(rows), sub.WarmupNum)
	}
	rows = rows[len(rows)-sub.WarmupNum:]
	if sub.Frequency == orm.FrequencyBar {
		seconds, err := utils.TFToSecSafe(sub.TimeFrame)
		if err != nil {
			return nil, err
		}
		step := int64(seconds) * 1000
		for i, row := range rows {
			if row.EndMS != row.TimeMS+step || i > 0 && row.TimeMS != rows[i-1].EndMS {
				return nil, fmt.Errorf("history has incomplete bar coverage")
			}
		}
		if rows[len(rows)-1].EndMS != anchor/step*step {
			return nil, fmt.Errorf("history does not reach the startup boundary")
		}
	}
	return rows, nil
}
