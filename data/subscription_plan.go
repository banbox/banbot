package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"sort"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/fin"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg/utils"
)

// Cleanup plan: compile each stream union once, preflight observation warmup
// before installing feeders, and own stop/join while preserving source readers.
type SubscriptionRequest struct {
	Subscription Subscription
	Consumer     string
	Required     bool
	MaxAgeMS     int64
}

type SubscriptionPlanOptions struct {
	Namespace              string
	AnchorMS, EndMS        int64
	PageRows, PrefetchRows int
	PageBytes              int64
	RequireManagedLive     bool
}

type SubscriptionConsumer struct {
	Name      string
	Required  bool
	MaxAgeMS  int64
	WarmupNum int
}
type PlannedStream struct {
	Subscription              Subscription
	Consumers                 []SubscriptionConsumer
	WarmupStartMS             int64
	EstimatedRows             int64
	EstimateKnown             bool
	SourceVersion, SchemaHash string
}

// SubscriptionPlan is immutable; exported views are independent copies.
type SubscriptionPlan struct {
	catalog  *DataSourceCatalog
	options  SubscriptionPlanOptions
	streams  []PlannedStream
	degraded []SubscriptionDegradation
}

// SubscriptionDegradation identifies the consumers affected by an optional
// source failure. It never appears on the installation's fatal Errors channel.
type SubscriptionDegradation struct {
	Source    string
	Consumers []SubscriptionConsumer
	Err       error
}

func streamRequired(stream PlannedStream) bool {
	for _, consumer := range stream.Consumers {
		if consumer.Required {
			return true
		}
	}
	return false
}

func mergeSubscriptionConsumer(consumers []SubscriptionConsumer, consumer SubscriptionConsumer) []SubscriptionConsumer {
	for i, previous := range consumers {
		if previous.Name != consumer.Name {
			continue
		}
		consumers[i].Required = previous.Required || consumer.Required
		consumers[i].WarmupNum = max(previous.WarmupNum, consumer.WarmupNum)
		if previous.MaxAgeMS == 0 || consumer.MaxAgeMS > 0 && consumer.MaxAgeMS < previous.MaxAgeMS {
			consumers[i].MaxAgeMS = consumer.MaxAgeMS
		}
		return consumers
	}
	return append(consumers, consumer)
}

func (p *SubscriptionPlan) Options() SubscriptionPlanOptions {
	if p == nil {
		return SubscriptionPlanOptions{}
	}
	return p.options
}

// SubscriptionBudgetReport describes logical input pages, not physical heap
// or RSS. Physical query branches, decoder buffers, driver allocations and
// retained warmup/aggregation/factor state require separate measurement.
type SubscriptionBudgetReport struct {
	StreamCount             int      `json:"stream_count"`
	PageRows                int      `json:"page_rows"`
	PrefetchRows            int      `json:"prefetch_rows"`
	ActivePageRowsEstimate  int64    `json:"active_page_rows_estimate"`
	DeclaredWarmupRows      int64    `json:"declared_warmup_rows"`
	PageBytes               int64    `json:"page_bytes"`
	ActivePageBytesEstimate int64    `json:"active_page_bytes_estimate,omitempty"`
	Scope                   string   `json:"scope"`
	Exclusions              []string `json:"exclusions"`
}

func (p *SubscriptionPlan) BudgetReport() SubscriptionBudgetReport {
	report := SubscriptionBudgetReport{Scope: "decoded logical input pages; estimates are not a process memory limit", Exclusions: []string{"physical query branches", "source transport/decoder and database driver buffers", "allocator/map spare capacity", "warmup/aggregation/factor retained state"}}
	if p == nil {
		return report
	}
	report.StreamCount, report.PageRows, report.PrefetchRows, report.PageBytes = len(p.streams), p.options.PageRows, p.options.PrefetchRows, p.options.PageBytes
	streams := int64(report.StreamCount)
	if streams > 0 {
		if int64(report.PageRows) > math.MaxInt64/streams {
			report.ActivePageRowsEstimate = math.MaxInt64
		} else {
			report.ActivePageRowsEstimate = int64(report.PageRows) * streams
		}
		if report.PageBytes > math.MaxInt64/streams {
			report.ActivePageBytesEstimate = math.MaxInt64
		} else {
			report.ActivePageBytesEstimate = report.PageBytes * streams
		}
	}
	for _, stream := range p.streams {
		warm := int64(stream.Subscription.WarmupNum)
		if warm > math.MaxInt64-report.DeclaredWarmupRows {
			report.DeclaredWarmupRows = math.MaxInt64
		} else {
			report.DeclaredWarmupRows += warm
		}
	}
	return report
}
func (p *SubscriptionPlan) Streams() []PlannedStream {
	if p == nil {
		return nil
	}
	streams := slices.Clone(p.streams)
	for i := range streams {
		streams[i].Subscription = cloneSubscription(streams[i].Subscription)
		streams[i].Consumers = slices.Clone(streams[i].Consumers)
	}
	return streams
}
func (p *SubscriptionPlan) Subscriptions() []Subscription {
	if p == nil {
		return nil
	}
	result := make([]Subscription, len(p.streams))
	for i, stream := range p.streams {
		result[i] = cloneSubscription(stream.Subscription)
	}
	return result
}

type SubscriptionSourceMetadata struct{ Version, SchemaHash string }

func (p *SubscriptionPlan) SourceMetadata() map[string]SubscriptionSourceMetadata {
	result := map[string]SubscriptionSourceMetadata{}
	if p != nil {
		for _, stream := range p.streams {
			result[stream.Subscription.Source] = SubscriptionSourceMetadata{stream.SourceVersion, stream.SchemaHash}
		}
	}
	return result
}
func cloneSubscription(sub Subscription) Subscription {
	sub.Fields, sub.SeriesFields = slices.Clone(sub.Fields), slices.Clone(sub.SeriesFields)
	if sub.Ins != nil {
		copySymbol := *sub.Ins
		sub.Ins = &copySymbol
	}
	return sub
}

func sourcePlanIdentity(source DataSource) (version, schema string, errorValue error) {
	if source == nil || source.Info() == nil {
		return "", "", fmt.Errorf("source metadata is required")
	}
	if versioner, ok := source.(DataSourceVersioner); ok {
		version = versioner.Version()
	}
	raw, err := json.Marshal(source.Info())
	if err != nil {
		return "", "", err
	}
	digest := sha256.Sum256(raw)
	return version, hex.EncodeToString(digest[:]), nil
}

func (c *DataSourceCatalog) CompileSubscriptionPlan(ctx context.Context, requests []SubscriptionRequest, options SubscriptionPlanOptions) (*SubscriptionPlan, error) {
	if c == nil {
		return nil, fmt.Errorf("subscription catalog is required")
	}
	if ctx == nil {
		return nil, fmt.Errorf("subscription context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if options.PageRows < 0 || options.PrefetchRows < 0 || options.PageBytes < 0 || options.EndMS < options.AnchorMS {
		return nil, fmt.Errorf("invalid subscription range or page budget")
	}
	if options.PageRows == 0 {
		options.PageRows = 20000
	}
	seen := make(map[string]*PlannedStream)
	plan := &SubscriptionPlan{catalog: c, options: options}
	for _, request := range requests {
		if request.Consumer == "" || request.MaxAgeMS < 0 {
			return nil, fmt.Errorf("subscription consumer and nonnegative freshness are required")
		}
		if fin.IsFinSource(request.Subscription.Source) {
			// A point-in-time reference view (strat.FinSub in strategies) is read through cursors over stored rows: it has
			// no data source, no feed and no warm-up, so it is not a stream of the plan.
			continue
		}
		items, err := c.NormalizeSubscriptions([]Subscription{request.Subscription})
		if err != nil {
			if request.Required {
				return nil, err
			}
			plan.degraded = append(plan.degraded, SubscriptionDegradation{Source: request.Subscription.Source, Consumers: []SubscriptionConsumer{{Name: request.Consumer, WarmupNum: request.Subscription.WarmupNum, MaxAgeMS: request.MaxAgeMS}}, Err: err})
			continue
		}
		sub := items[0]
		key := sub.Key().String()
		stream := seen[key]
		if stream == nil {
			stream = &PlannedStream{Subscription: cloneSubscription(sub)}
			seen[key] = stream
		} else {
			if !sameSubscriptionInstrument(stream.Subscription.Ins, sub.Ins) {
				return nil, fmt.Errorf("stream %s has conflicting SID identity", key)
			}
			stream.Subscription.WarmupNum = max(stream.Subscription.WarmupNum, sub.WarmupNum)
			stream.Subscription.Fields = orm.MergeSeriesFields(stream.Subscription.Fields, sub.Fields)
			stream.Subscription.SeriesFields = orm.MergeSeriesFields(stream.Subscription.SeriesFields, sub.SeriesFields)
		}
		consumer := SubscriptionConsumer{Name: request.Consumer, Required: request.Required, MaxAgeMS: request.MaxAgeMS, WarmupNum: sub.WarmupNum}
		stream.Consumers = mergeSubscriptionConsumer(stream.Consumers, consumer)
	}
	if options.PrefetchRows > 0 && len(seen) > 0 {
		if len(seen) > options.PrefetchRows {
			return nil, fmt.Errorf("prefetch budget cannot hold one row per stream")
		}
		options.PageRows = min(options.PageRows, options.PrefetchRows/len(seen))
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	plan.options = options
	for _, key := range keys {
		stream := seen[key]
		start, err := c.SubscriptionWarmupStart(ctx, []*orm.Subscription{&stream.Subscription}, options.AnchorMS)
		if err != nil {
			if streamRequired(*stream) {
				return nil, err
			}
			plan.degraded = append(plan.degraded, SubscriptionDegradation{Source: stream.Subscription.Source, Consumers: slices.Clone(stream.Consumers), Err: err})
			continue
		}
		stream.WarmupStartMS = start
		if stream.Subscription.Frequency == orm.FrequencyBar {
			seconds, _ := utils.TFToSecSafe(stream.Subscription.TimeFrame)
			step := int64(seconds) * 1000
			if step > 0 && start >= 0 && options.EndMS >= start {
				stream.EstimatedRows = (options.EndMS - start) / step
				stream.EstimateKnown = true
			}
		}
		if stream.Subscription.Source != orm.SeriesSourceKline {
			stream.SourceVersion, stream.SchemaHash, err = sourcePlanIdentity(c.GetDataSource(stream.Subscription.Source))
			if err != nil {
				if streamRequired(*stream) {
					return nil, err
				}
				plan.degraded = append(plan.degraded, SubscriptionDegradation{Source: stream.Subscription.Source, Consumers: slices.Clone(stream.Consumers), Err: err})
				continue
			}
		}
		sort.Slice(stream.Consumers, func(i, j int) bool { return stream.Consumers[i].Name < stream.Consumers[j].Name })
		plan.streams = append(plan.streams, *stream)
	}
	return plan, nil
}

func (p *SubscriptionPlan) validate(catalog *DataSourceCatalog) error {
	if p == nil || p.catalog != catalog {
		return fmt.Errorf("subscription plan belongs to another source catalog")
	}
	for _, stream := range p.streams {
		if stream.Subscription.Source == orm.SeriesSourceKline {
			continue
		}
		version, schema, err := sourcePlanIdentity(catalog.GetDataSource(stream.Subscription.Source))
		if err != nil {
			return err
		}
		if version != stream.SourceVersion || schema != stream.SchemaHash {
			return fmt.Errorf("source %s changed after plan compilation", stream.Subscription.Source)
		}
	}
	return nil
}

func (p *SubscriptionPlan) Validate() error {
	if p == nil {
		return fmt.Errorf("subscription plan is required")
	}
	return p.validate(p.catalog)
}

// Bootstrap reads/writes source history using each stream's own observation
// lookback. Kline coverage and aggregation stay with the specialized provider.
func (p *SubscriptionPlan) Bootstrap(ctx context.Context, repo series.SeriesRepo) error {
	if ctx == nil {
		return fmt.Errorf("subscription context is required")
	}
	if err := p.Validate(); err != nil {
		return err
	}
	ctx = orm.WithSeriesReadByteLimit(ctx, p.options.PageBytes)
	ctx = context.WithValue(ctx, historyPageRowsKey{}, p.options.PageRows)
	for _, stream := range p.streams {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := p.options.EndMS
		if stream.Subscription.Frequency == orm.FrequencyEvent && end < math.MaxInt64 {
			// Replay includes the final event timestamp; history fetch ranges use
			// an exclusive upper bound.
			end++
		}
		if stream.Subscription.Source == orm.SeriesSourceKline || stream.WarmupStartMS >= end {
			continue
		}
		if err := p.catalog.EnsureSeriesSubsRange(ctx, repo, []*orm.Subscription{&stream.Subscription}, stream.WarmupStartMS, end); err != nil {
			return err
		}
	}
	return nil
}

func (p *HistProvider) InstallSubscriptionPlan(ctx context.Context, plan *SubscriptionPlan) error {
	if p == nil {
		return fmt.Errorf("historical provider is required")
	}
	if err := plan.validate(p.catalog); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := p.SetSeriesPrefetch(plan.options.PageRows, plan.options.PrefetchRows); err != nil {
		return err
	}
	if err := p.SetSeriesPageBytes(plan.options.PageBytes); err != nil {
		return err
	}
	p.compiledSubscriptions = plan
	if err := p.SetSubscriptions(plan.Subscriptions()); err != nil {
		p.compiledSubscriptions = nil
		return err
	}
	return nil
}

func (p *HistProvider) subscriptionWarmupStart(ctx context.Context, sub *orm.Subscription, anchorMS int64) (int64, error) {
	if plan := p.compiledSubscriptions; plan != nil && plan.options.AnchorMS == anchorMS {
		for _, stream := range plan.streams {
			if stream.Subscription.Key() == sub.Key() {
				return stream.WarmupStartMS, nil
			}
		}
	}
	return p.catalog.SubscriptionWarmupStart(ctx, []*orm.Subscription{sub}, anchorMS)
}
