package data

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"

	"github.com/banbox/banbot/orm"
)

// Installation of a compiled plan on a provider. A SubscriptionInstallation is an explicit state machine:
//
//	Planned   groups built from the plan, nothing started
//	Warming   source producers run; history is read and fed to the sink (subscription_warmup.go)
//	Verified  the consumer accepted the warm-up and the sources still match the plan; emissions queue
//	Active    the queue is flushed in order and live emissions go straight to the sink
//	Closed    stopped, by the owner or by a failure; terminal
//
// Each transition is one function (begin, verify, activate, Stop) and a transition out of order is an error.

// LiveSourceSubscription explicitly owns producers that outlive SubscribeLive.
// Stop seals intake without waiting; Join runs from the owner after Stop.
type LiveSourceSubscription interface {
	Stop()
	Join() error
}

// LiveSourceErrors is implemented by handles with asynchronous producer errors.
// The installation monitors it and freezes intake before reporting failure.
type LiveSourceErrors interface{ Errors() <-chan error }
type ManagedLiveSource interface {
	// Each call returns an independently owned subscription, or rejects the
	// additional call. Stopping one handle must not stop another subscription.
	SubscribeManaged(context.Context, []*orm.Subscription, DataSink) (LiveSourceSubscription, error)
}

type liveSourceGroup struct {
	installation *SubscriptionInstallation
	name         string
	consumers    []SubscriptionConsumer
	streams      map[orm.StreamKey]bool
	required     bool
	ctx          context.Context
	cancel       context.CancelFunc
	handle       LiveSourceSubscription
	disabled     bool // guarded by installation.mu
	joinOnce     sync.Once
	joinErr      error
}

func (g *liveSourceGroup) Emit(sub *orm.Subscription, rows []*orm.DataRecord) error {
	if sub == nil || sub.Ins == nil || !g.streams[sub.Key()] {
		err := fmt.Errorf("source %s emitted an undeclared subscription", g.name)
		g.installation.reportGroup(g, err)
		return err
	}
	for _, row := range rows {
		if row == nil || row.Sid != sub.Ins.ID {
			err := fmt.Errorf("source %s emitted a foreign or nil row", g.name)
			g.installation.reportGroup(g, err)
			return err
		}
	}
	return g.installation.emit(sub, rows, g)
}
func (g *liveSourceGroup) AwaitLiveReady(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.ctx.Done():
		return g.ctx.Err()
	case <-g.installation.ready:
		if err := ctx.Err(); err != nil {
			return err
		}
		return g.ctx.Err()
	}
}

func (g *liveSourceGroup) join() error {
	g.joinOnce.Do(func() {
		if g.handle != nil {
			g.joinErr = g.handle.Join()
		}
	})
	return g.joinErr
}

type installState int

const (
	installPlanned installState = iota
	installWarming
	installVerified
	installActive
	installClosed
)

func (st installState) String() string {
	return [...]string{"planned", "warming", "verified", "active", "closed"}[st]
}

// advance moves the installation from one state to the next one. It reports false, and changes nothing, when the
// installation is not in the state the transition leaves or the step skips one (Closed is entered by Stop only
// and is terminal).
func (s *SubscriptionInstallation) advance(from, to installState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != from || to != from+1 {
		return false
	}
	s.state = to
	return true
}

// begin is Planned -> Warming: the source producers are started.
func (s *SubscriptionInstallation) begin() { s.advance(installPlanned, installWarming) }

// verify is Warming -> Verified: the consumer accepted the warm-up and every source still matches the plan.
func (s *SubscriptionInstallation) verify(plan *SubscriptionPlan) error {
	if err := s.warmupReady(plan.options.AnchorMS); err != nil {
		return err
	}
	if err := s.validateSources(plan); err != nil {
		return err
	}
	if !s.advance(installWarming, installVerified) {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		return fmt.Errorf("subscription installation is %s, not warming", s.stateOf())
	}
	return nil
}

func (s *SubscriptionInstallation) stateOf() installState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

type SubscriptionInstallation struct {
	ctx                  context.Context
	cancel               context.CancelFunc
	stopOnce             sync.Once
	mu                   sync.Mutex
	state                installState // guarded by mu
	firstErr             error
	pending              []subscriptionEmission
	pendingRows          int
	startupBudget        int
	callbacks, producers sync.WaitGroup
	managed              []*liveSourceGroup
	groups               map[string]*liveSourceGroup
	degraded             []SubscriptionDegradation
	stopProvider         func()
	joinProvider         func()
	sink                 DataSink
	errors               chan error
	ready                chan struct{}
}

type subscriptionEmission struct {
	sub    *orm.Subscription
	rows   []*orm.DataRecord
	series []*orm.DataSeries
	group  *liveSourceGroup
}

// LiveSeriesSink retains adjustment and runtime metadata of typed kline rows.
// Side-source adapters continue to use the compact storage DataRecord contract.
type LiveSeriesSink interface {
	EmitSeries(*orm.Subscription, []*orm.DataSeries) error
	WarmupSeries(*orm.Subscription, []*orm.DataSeries) error
}

func (s *SubscriptionInstallation) Errors() <-chan error { return s.errors }

// Activate opens a prepared installation after its owner commits the consumer
// generation. Source failures after this point are failures of that generation.
func (s *SubscriptionInstallation) Activate() error { return s.activate() }

// CommitPrepared linearizes owner publication with source failure reporting.
// The callback must not call installation methods while this lock is held.
func (s *SubscriptionInstallation) CommitPrepared(commit func() error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.firstErr != nil {
		return s.firstErr
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.state != installVerified {
		return fmt.Errorf("fresh prepared subscription required for publication")
	}
	return commit()
}

func (s *SubscriptionInstallation) Degradations() []SubscriptionDegradation {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := slices.Clone(s.degraded)
	for i := range result {
		result[i].Consumers = slices.Clone(result[i].Consumers)
	}
	return result
}

// AwaitLiveReady lets a managed producer wait for whole-plan readiness in its
// owned goroutine. SubscribeManaged itself must return its prepared handle.
func (s *SubscriptionInstallation) AwaitLiveReady(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ctx.Done():
		return s.ctx.Err()
	case <-s.ready:
		return nil
	}
}
func (s *SubscriptionInstallation) Stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.state = installClosed
		s.pending = nil
		managed := slices.Clone(s.managed)
		s.mu.Unlock()
		s.cancel()
		if prepared, ok := s.sink.(interface{ DiscardPreparedSeries() }); ok {
			prepared.DiscardPreparedSeries()
		}
		for _, source := range managed {
			source.handle.Stop()
		}
		if s.stopProvider != nil {
			s.stopProvider()
		}
	})
}
func (s *SubscriptionInstallation) Join() error {
	if s == nil {
		return nil
	}
	s.producers.Wait()
	for _, source := range s.managed {
		if err := source.join(); err != nil {
			s.reportGroup(source, err)
		}
	}
	s.callbacks.Wait()
	if s.joinProvider != nil {
		s.joinProvider()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.firstErr
}
func (s *SubscriptionInstallation) report(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
	select {
	case s.errors <- err:
	default:
	}
	s.Stop()
}
func (s *SubscriptionInstallation) reportGroup(group *liveSourceGroup, err error) {
	if err == nil {
		return
	}
	if group == nil || group.required {
		s.report(err)
		return
	}
	s.mu.Lock()
	if group.disabled {
		s.mu.Unlock()
		return
	}
	group.disabled = true
	s.degraded = append(s.degraded, SubscriptionDegradation{Source: group.name, Consumers: slices.Clone(group.consumers), Err: err})
	kept := s.pending[:0]
	for _, emission := range s.pending {
		if emission.group == group {
			s.pendingRows -= len(emission.rows)
		} else {
			kept = append(kept, emission)
		}
	}
	s.pending = kept
	handle := group.handle
	s.mu.Unlock()
	group.cancel()
	if handle != nil {
		handle.Stop()
	}
}
func (s *SubscriptionInstallation) Emit(sub *orm.Subscription, rows []*orm.DataRecord) error {
	var group *liveSourceGroup
	if sub != nil {
		group = s.groups[sub.Source]
	}
	return s.emit(sub, rows, group)
}
func (s *SubscriptionInstallation) emit(sub *orm.Subscription, rows []*orm.DataRecord, group *liveSourceGroup) error {
	return s.emitRows(sub, rows, nil, group)
}
func (s *SubscriptionInstallation) emitRows(sub *orm.Subscription, rows []*orm.DataRecord, series []*orm.DataSeries, group *liveSourceGroup) error {
	s.mu.Lock()
	if s.state == installClosed || group != nil && group.disabled {
		s.mu.Unlock()
		return context.Canceled
	}
	if s.state != installActive {
		if s.pendingRows+len(rows) > s.startupBudget {
			s.mu.Unlock()
			err := fmt.Errorf("subscription startup row budget exceeded")
			s.reportGroup(group, err)
			return err
		}
		if sub == nil {
			s.mu.Unlock()
			err := fmt.Errorf("subscription source emitted a nil subscription")
			s.reportGroup(group, err)
			return err
		}
		cp := cloneSubscription(*sub)
		s.pending = append(s.pending, subscriptionEmission{sub: &cp, rows: cloneStartupRows(rows), series: cloneStartupSeries(series), group: group})
		s.pendingRows += len(rows)
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	return s.deliverRows(sub, rows, series, group)
}

func (s *SubscriptionInstallation) deliver(sub *orm.Subscription, rows []*orm.DataRecord, group *liveSourceGroup) error {
	return s.deliverRows(sub, rows, nil, group)
}
func (s *SubscriptionInstallation) deliverRows(sub *orm.Subscription, rows []*orm.DataRecord, series []*orm.DataSeries, group *liveSourceGroup) error {
	s.mu.Lock()
	if s.state == installClosed {
		s.mu.Unlock()
		return context.Canceled
	}
	if group != nil && group.disabled {
		s.mu.Unlock()
		return nil
	}
	s.callbacks.Add(1)
	s.mu.Unlock()
	defer s.callbacks.Done()
	var err error
	if typed, ok := s.sink.(LiveSeriesSink); ok && series != nil {
		err = typed.EmitSeries(sub, series)
	} else {
		err = s.sink.Emit(sub, rows)
	}
	if err != nil {
		s.reportGroup(group, err)
		return err
	}
	return nil
}

func (s *SubscriptionInstallation) activate() error {
	for {
		s.mu.Lock()
		if err := s.ctx.Err(); err != nil {
			s.mu.Unlock()
			return err
		}
		if s.state == installClosed {
			err := s.firstErr
			s.mu.Unlock()
			if err == nil {
				err = context.Canceled
			}
			return err
		}
		if s.state == installActive {
			s.mu.Unlock()
			return nil
		}
		if s.state != installVerified {
			st := s.state
			s.mu.Unlock()
			return fmt.Errorf("subscription installation is %s, activation needs a verified one", st)
		}
		pending := s.pending
		s.pending = nil
		s.pendingRows = 0
		if len(pending) == 0 {
			s.state = installActive
			close(s.ready)
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		for _, emission := range pending {
			if err := s.deliverRows(emission.sub, emission.rows, emission.series, emission.group); err != nil {
				if emission.group == nil || emission.group.required {
					return err
				}
			}
		}
	}
}

func cloneStartupRows(rows []*orm.DataRecord) []*orm.DataRecord {
	result := make([]*orm.DataRecord, len(rows))
	for i, row := range rows {
		if row != nil {
			copyRow := *row
			copyRow.Values = cloneStartupValue(reflect.ValueOf(row.Values)).Interface().(map[string]any)
			result[i] = &copyRow
		}
	}
	return result
}
func cloneStartupValue(value reflect.Value) reflect.Value {
	if !value.IsValid() {
		return value
	}
	switch value.Kind() {
	case reflect.Interface:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.New(value.Type()).Elem()
		result.Set(cloneStartupValue(value.Elem()))
		return result
	case reflect.Map:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.MakeMapWithSize(value.Type(), value.Len())
		iter := value.MapRange()
		for iter.Next() {
			result.SetMapIndex(iter.Key(), cloneStartupValue(iter.Value()))
		}
		return result
	case reflect.Slice:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.MakeSlice(value.Type(), value.Len(), value.Len())
		for i := 0; i < value.Len(); i++ {
			result.Index(i).Set(cloneStartupValue(value.Index(i)))
		}
		return result
	case reflect.Array:
		result := reflect.New(value.Type()).Elem()
		for i := 0; i < value.Len(); i++ {
			result.Index(i).Set(cloneStartupValue(value.Index(i)))
		}
		return result
	case reflect.Ptr:
		if value.IsNil() {
			return reflect.Zero(value.Type())
		}
		result := reflect.New(value.Type().Elem())
		result.Elem().Set(cloneStartupValue(value.Elem()))
		return result
	case reflect.Struct:
		result := reflect.New(value.Type()).Elem()
		result.Set(value)
		for i := 0; i < value.NumField(); i++ {
			if value.Field(i).CanInterface() && result.Field(i).CanSet() {
				result.Field(i).Set(cloneStartupValue(value.Field(i)))
			}
		}
		return result
	default:
		return value
	}
}

func (s *SubscriptionInstallation) addManaged(group *liveSourceGroup, handle LiveSourceSubscription) {
	s.mu.Lock()
	group.handle = handle
	s.managed = append(s.managed, group)
	stopped := s.state == installClosed || group.disabled
	s.mu.Unlock()
	if stopped {
		handle.Stop()
	}
	if reporter, ok := handle.(LiveSourceErrors); ok && reporter.Errors() != nil {
		s.producers.Add(1)
		go func() {
			defer s.producers.Done()
			select {
			case <-group.ctx.Done():
				return
			case err, open := <-reporter.Errors():
				if open && err != nil {
					s.reportGroup(group, err)
				}
			}
		}()
	}
}

// InstallLivePlan prepares every group before starting producers. Managed
// sources report startup success synchronously. Legacy SubscribeLive adapters
// run under a cancellable context and must join their own producers before
// returning, or implement ManagedLiveSource for an explicit lifetime handle.
func (c *DataSourceCatalog) InstallLivePlan(ctx context.Context, plan *SubscriptionPlan, sink DataSink) (*SubscriptionInstallation, error) {
	installation, err := c.prepareLivePlan(ctx, plan, sink, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := plan.warmupLive(installation); err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	if err := installation.verify(plan); err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	if err := installation.activate(); err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	return installation, nil
}

// PrepareLivePlan owns and warms a side-source candidate while retaining its
// bounded startup queue. It emits no live callbacks until Activate. Kline
// feeder replacement requires a provider-specific generation contract.
func (c *DataSourceCatalog) PrepareLivePlan(ctx context.Context, plan *SubscriptionPlan, sink DataSink) (*SubscriptionInstallation, error) {
	if plan == nil {
		return nil, fmt.Errorf("subscription plan is required")
	}
	for _, stream := range plan.streams {
		if stream.Subscription.Source == orm.SeriesSourceKline {
			return nil, fmt.Errorf("prepared replacement requires side sources; kline generation replacement is unavailable")
		}
	}
	installation, err := c.prepareLivePlan(ctx, plan, sink, nil, nil)
	if err == nil {
		err = plan.warmupLive(installation)
	}
	if err == nil {
		err = installation.verify(plan)
	}
	if err != nil {
		if installation != nil {
			installation.Stop()
			_ = installation.Join()
		}
		return nil, err
	}
	return installation, nil
}

func (c *DataSourceCatalog) prepareLivePlan(ctx context.Context, plan *SubscriptionPlan, sink DataSink, stopProvider, joinProvider func()) (*SubscriptionInstallation, error) {
	if sink == nil {
		return nil, fmt.Errorf("subscription sink is required")
	}
	if plan == nil || plan.catalog != c {
		return nil, fmt.Errorf("subscription plan belongs to another source catalog")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ownedCtx, cancel := context.WithCancel(ctx)
	installation := &SubscriptionInstallation{ctx: ownedCtx, cancel: cancel, sink: sink, errors: make(chan error, 1), ready: make(chan struct{}), groups: make(map[string]*liveSourceGroup), degraded: slices.Clone(plan.degraded)}
	installation.stopProvider, installation.joinProvider = stopProvider, joinProvider
	installation.startupBudget = plan.options.PrefetchRows
	if installation.startupBudget == 0 {
		installation.startupBudget = plan.options.PageRows * max(1, len(plan.streams))
	}
	groups := make(map[string][]*orm.Subscription)
	for _, stream := range plan.streams {
		sub := stream.Subscription
		if sub.Source != orm.SeriesSourceKline {
			cp := sub
			groups[sub.Source] = append(groups[sub.Source], &cp)
			group := installation.groups[sub.Source]
			if group == nil {
				groupCtx, groupCancel := context.WithCancel(ownedCtx)
				group = &liveSourceGroup{installation: installation, name: sub.Source, ctx: groupCtx, cancel: groupCancel, streams: make(map[orm.StreamKey]bool)}
				installation.groups[sub.Source] = group
			}
			group.required = group.required || streamRequired(stream)
			group.streams[sub.Key()] = true
			for _, consumer := range stream.Consumers {
				group.consumers = mergeSubscriptionConsumer(group.consumers, consumer)
			}
		}
	}
	var legacy []string
	for _, stream := range plan.streams {
		name := stream.Subscription.Source
		if name == orm.SeriesSourceKline {
			continue
		}
		version, schema, err := sourcePlanIdentity(c.GetDataSource(name))
		if err == nil && (version != stream.SourceVersion || schema != stream.SchemaHash) {
			err = fmt.Errorf("source %s changed after plan compilation", name)
		}
		if err != nil {
			group := installation.groups[name]
			if group.required {
				cancel()
				return nil, err
			}
			installation.reportGroup(group, err)
		}
	}
	if plan.options.RequireManagedLive {
		for name := range groups {
			if _, ok := c.GetDataSource(name).(ManagedLiveSource); !ok {
				err := fmt.Errorf("source %s requires an explicit managed readiness and join contract", name)
				group := installation.groups[name]
				if group.required {
					cancel()
					return nil, err
				}
				installation.reportGroup(group, err)
			}
		}
	}
	go func() { <-ownedCtx.Done(); installation.Stop() }()
	installation.begin()
	for _, name := range sortedSourceNames(groups) {
		group := installation.groups[name]
		installation.mu.Lock()
		disabled := group.disabled
		installation.mu.Unlock()
		if disabled {
			continue
		}
		source := c.GetDataSource(name)
		if managed, ok := source.(ManagedLiveSource); ok {
			handle, err := managed.SubscribeManaged(group.ctx, groups[name], group)
			if handle != nil {
				installation.addManaged(group, handle)
			}
			if err == nil && handle == nil {
				err = fmt.Errorf("source %s did not return an owned subscription", name)
			}
			if err != nil {
				err = fmt.Errorf("source %s startup: %w", name, err)
				if !group.required {
					installation.reportGroup(group, err)
					_ = group.join()
					continue
				}
				installation.Stop()
				_ = installation.Join()
				return nil, err
			}
		} else {
			legacy = append(legacy, name)
		}
	}
	installation.producers.Add(len(legacy))
	for _, name := range legacy {
		go func() {
			defer installation.producers.Done()
			group := installation.groups[name]
			err := c.GetDataSource(name).SubscribeLive(group.ctx, groups[name], group)
			if err != nil && group.ctx.Err() == nil {
				installation.reportGroup(group, fmt.Errorf("source %s subscription: %w", name, err))
			}
		}()
	}
	return installation, nil
}

// NewLiveSourceProvider composes event/side sources without a kline socket.
// A plan containing klines still requires the ordinary live feeder factory.
func NewLiveSourceProvider(catalog *DataSourceCatalog) *LiveProvider {
	return &LiveProvider{catalog: catalog}
}

func (p *LiveProvider) InstallSubscriptionPlan(ctx context.Context, plan *SubscriptionPlan, sink DataSink) (*SubscriptionInstallation, error) {
	installation, err := p.PrepareSubscriptionPlan(ctx, plan, sink)
	if err != nil {
		return nil, err
	}
	if err := installation.activate(); err != nil {
		installation.Stop()
		_ = installation.Join()
		return nil, err
	}
	return installation, nil
}
