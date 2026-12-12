package entry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
)

// hubRun carries the registered Hub accounts of one robot run.
type hubRun struct {
	session  *explicitEntrySession
	snapshot *config.Snapshot
	public   *config.Snapshot
	spec     *config.RunSpec
	groups   map[string][]runner.Config
	merged   map[string]runner.Config
	// tsConfigs are the time-series-only accounts' declarations.
	tsConfigs map[string]runner.Config
	all       []string
	bindings  []FactorLiveBinding
	clients   []*execution.HubClient
}

// runFactorHubSpec runs the Hub robots of a factor run: public venue sessions only, one registered Hub account
// and one goroutine per account.
func runFactorHubSpec(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec, groups map[string][]runner.Config, merged map[string]runner.Config, accounts, tsAccounts []string, out io.Writer, startup live.ShellStartupFunc, sourceOptions data.SubscriptionPlanOptions) (result error) {
	session, snapshot, openErr := openExplicitEntrySessionFromSpecContext(ctx, args, spec, "factor", "trade")
	if openErr != nil {
		return openErr
	}
	defer func() { result = errors.Join(result, closeFactorLiveSession(session, nil)) }()
	public, err := robotPublicSnapshot(snapshot)
	if err != nil {
		return err
	}
	if err := ensureRobotPublicExchange(session, public); err != nil {
		return err
	}
	if err := session.liveLauncher(TopologyHub).StartProfiles(); err != nil {
		return err
	}
	run := &hubRun{session: session, snapshot: snapshot, public: public, spec: spec, groups: groups, merged: merged, tsConfigs: map[string]runner.Config{}}
	if len(tsAccounts) > 0 {
		if run.tsConfigs, err = buildTimeSeriesLiveConfigs(spec); err != nil {
			return err
		}
	}
	run.all = append(append([]string(nil), accounts...), tsAccounts...)
	run.bindings = make([]FactorLiveBinding, len(run.all))
	run.clients = make([]*execution.HubClient, len(run.all))
	defer func() {
		for _, client := range run.clients {
			if client != nil {
				client.Close()
			}
		}
	}()
	for i, account := range run.all {
		if err := run.register(ctx, i, account); err != nil {
			return err
		}
	}
	return run.start(ctx, out, startup, sourceOptions)
}

// register builds the public binding of one account and registers it with the Hub.
func (r *hubRun) register(ctx context.Context, i int, account string) error {
	provider, _ := accountExecutionFields(r.spec.Config(), account)["live_provider"].(string)
	if provider != "" && provider != "banexg" && provider != "hub" {
		return errors.New("factor: cannot mix Hub and embedded execution providers")
	}
	c, isFactor := r.merged[account]
	if !isFactor {
		c = r.tsConfigs[account]
	}
	venue, venueErr := r.session.accountVenue(r.snapshot.View(), account)
	if venueErr != nil {
		return venueErr
	}
	var binding FactorLiveBinding
	var err error
	if isFactor {
		binding, err = robotPublicBinding(ctx, venue, r.session.liveMarkets(), r.public, &c)
	} else {
		binding, err = robotTSBinding(ctx, venue, r.session.liveMarkets(), r.snapshot.View(), r.public, &c)
	}
	if err != nil {
		return err
	}
	if isFactor {
		r.merged[account] = c
	} else {
		r.tsConfigs[account] = c
	}
	if _, err := r.session.prepareMixedLiveBinding(r.snapshot, c, &binding); err != nil {
		return err
	}
	socket, err := robotHubSocket(r.spec, account, r.snapshot.DataDir)
	if err != nil {
		return err
	}
	r.clients[i] = execution.NewHubClient(socket)
	configs := r.groups[account]
	if len(configs) == 0 {
		configs = []runner.Config{c}
	}
	if binding.Account, err = registerRobotHubAccount(ctx, r.clients[i], r.snapshot, configs, binding); err != nil {
		return err
	}
	r.bindings[i] = binding
	return nil
}

// start runs one goroutine per account and joins their results; the first account to end cancels the others.
func (r *hubRun) start(ctx context.Context, out io.Writer, startup live.ShellStartupFunc, sourceOptions data.SubscriptionPlanOptions) (result error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, len(r.all))
	writer := &factorLiveWriter{Writer: out}
	for i, account := range r.all {
		go func(i int, account string) {
			var err error
			if configs := r.groups[account]; len(configs) > 0 {
				err = r.session.runFactorHubAccount(ctx, r.snapshot, configs, r.bindings[i], r.clients[i], writer, startup, sourceOptions)
			} else {
				err = r.session.runTimeSeriesHubAccount(ctx, r.snapshot, r.tsConfigs[account], r.bindings[i], r.clients[i], startup)
			}
			results <- err
			cancel()
		}(i, account)
	}
	for range r.all {
		result = errors.Join(result, <-results)
	}
	return result
}

// runFactorHubAccount runs one Hub-owned factor robot: assemble the launch, start it, run the engines.
func (s *explicitEntrySession) runFactorHubAccount(ctx context.Context, snapshot *config.Snapshot, configs []runner.Config, binding FactorLiveBinding, client *execution.HubClient, out io.Writer, startup live.ShellStartupFunc, sourceOptions data.SubscriptionPlanOptions) (result error) {
	journal := openRobotLifecycle(snapshot, binding.Account)
	defer finishRobotLifecycle(journal, &result)
	c, err := factorLiveAccountConfig(configs)
	if err != nil {
		return err
	}
	robot, err := s.factorHubRobot(ctx, snapshot, c, &binding, client, journal, startup, sourceOptions)
	if err != nil {
		return err
	}
	launcher := s.liveLauncher(TopologyHub)
	handle, err := launcher.Open(ctx, robot)
	if err != nil {
		return err
	}
	defer handle.Shutdown()
	return runFactorHubEngines(ctx, launcher, handle, configs, &binding, client, journal, out, robot.Options.Config, c.AccountID)
}

// factorHubRobot assembles the launch of a Hub factor robot. Robot runtimes own public inputs and computation
// only: even dry_run account execution and authoritative funding settlement belong to the Hub.
func (s *explicitEntrySession) factorHubRobot(ctx context.Context, snapshot *config.Snapshot, c runner.Config, binding *FactorLiveBinding, client *execution.HubClient, journal *lifecycle.Journal, startup live.ShellStartupFunc, sourceOptions data.SubscriptionPlanOptions) (LiveRobot, error) {
	catalog, err := bindingCatalog(binding)
	if err != nil {
		return LiveRobot{}, err
	}
	cfg := s.liveAccountConfig(snapshot, c.AccountID)
	venue, venueErr := s.bindingVenue(snapshot.View(), binding, c.AccountID)
	if venueErr != nil {
		return LiveRobot{}, venueErr
	}
	options := s.liveRuntimeOptions(ctx, snapshot, cfg, venue, catalog, sourceOptions)
	options.Mode, options.HubMarketData = core.RunModeData, true
	if binding.Legacy != nil {
		if options.HubOrderBridge, err = robotTSHubBridge(snapshot, *binding, client); err != nil {
			return LiveRobot{}, err
		}
		options.Mode = core.RunModeLive
	}
	robot := LiveRobot{Account: c.AccountID, Snapshot: snapshot, Options: options, Symbols: binding.Symbols, Journal: journal,
		LifecycleOwner: client.LifecycleReader(binding.Account), Startup: startup, BindJobs: legacyJobsBinder(binding)}
	if binding.Legacy == nil {
		// Factor-only robot: no time-series order manager, so give metrics and
		// the dashboard a read-only (cached) view of the Hub account.
		risk := execution.PortfolioRisk{MarginRate: c.Execution.MarginRate, MaxAccountMargin: c.Execution.MaxAccountMargin, MaxVirtualGross: c.Execution.MaxVirtualGross}
		robot.AfterCompose = func(rt *runtimepkg.Runtime) (func(), error) {
			release, bindErr := biz.BindHubAccountReader(rt.BizDeps(), client, binding.Account, risk)
			return release, bindErr
		}
	}
	return robot, nil
}

// factorEngines are the live engines of one robot with the per-engine data the runtime binds them with.
type factorEngines struct {
	engines   []*runner.Live
	configs   []runner.Config
	intervals []int64
	mappers   []func(*orm.DataSeries, int64) (factor.VersionRecord, error)
}

// add registers a built engine of config index i.
func (f *factorEngines) add(engine *runner.Live, interval int64, record func(*orm.DataSeries, int64) (factor.VersionRecord, error)) {
	f.engines = append(f.engines, engine)
	f.intervals = append(f.intervals, interval)
	f.mappers = append(f.mappers, record)
}

// shutdown stops every engine, then joins them.
func (f *factorEngines) shutdown() (result error) {
	for _, engine := range f.engines {
		engine.Stop()
	}
	for _, engine := range f.engines {
		result = errors.Join(result, engine.Join(context.Background()))
	}
	return result
}

// newHubFactorEngines builds one live engine per strategy, each writing through its own Hub writer lease.
func newHubFactorEngines(ctx context.Context, rt *runtimepkg.Runtime, configs []runner.Config, binding *FactorLiveBinding, client *execution.HubClient, out io.Writer) (*factorEngines, error) {
	group := runner.NewComputationGroup()
	f := &factorEngines{configs: append([]runner.Config(nil), configs...)}
	for i, c := range f.configs {
		prepared, err := runner.PreparePortfolioConfig(c)
		if err != nil {
			return f, err
		}
		f.configs[i] = prepared
		writer, err := client.WriterLease(ctx, binding.Account, execution.StrategyID(c.StrategyID))
		if err != nil {
			return f, err
		}
		var nonce [24]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return f, err
		}
		claim := execution.StrategyWriterClaim{Strategy: execution.StrategyID(c.StrategyID), WriterID: "factor-" + hex.EncodeToString(nonce[:]), ExpectedEpoch: writer.Epoch}
		sink, err := runner.NewHubAccountSink(ctx, client, binding.Account, claim, prepared)
		if err != nil {
			return f, err
		}
		sink.Clock = rt.Clock.TimeMS
		f.configs[i].ComputationGroup = group
		f.configs[i].ComputationContext = runner.ComputationContext{DataNamespace: rt.ID, ClockDomain: rt.ID, SamplingIdentity: "live-publication-v1"}
		engine, err := runner.NewLive(f.configs[i], sink, rt.Clock.TimeMS, &runner.JSONOutput{Writer: out, SIDs: c.Snapshot.Universe.Evaluation, NoPanel: c.Panel == "none"})
		if err != nil {
			return f, err
		}
		f.add(engine, c.DecisionInterval, binding.Record)
	}
	return f, nil
}

// runFactorHubEngines runs the engines of a started Hub factor robot until the context, the runtime, the
// provider or a source ends.
func runFactorHubEngines(ctx context.Context, launcher *Launcher, handle *LiveHandle, configs []runner.Config, binding *FactorLiveBinding, client *execution.HubClient, journal *lifecycle.Journal, out io.Writer, cfg *config.Config, accountID string) (result error) {
	rt := handle.Runtime
	engines, err := newHubFactorEngines(ctx, rt, configs, binding, client, out)
	defer func() { result = errors.Join(result, engines.shutdown()) }()
	if err != nil {
		return err
	}
	provider, failures, bindErr := rt.BindFactorsLive(engines.engines, binding.Record, engines.intervals) // *errs.Error: do not store in `err` (typed-nil)
	if bindErr != nil {
		return bindErr
	}
	defer func() {
		rt.Stop()
		if stopErr := provider.Stop(); stopErr != nil {
			result = errors.Join(result, stopErr)
		}
		provider.Join()
	}()
	installation, err := rt.InstallFactorsLive(provider, engines.engines, engines.configs, engines.mappers)
	if err != nil {
		return err
	}
	defer func() { installation.Stop(); result = errors.Join(result, installation.Join()) }()
	if cfg.APIServer != nil && cfg.APIServer.Enable {
		installation.ExposeDashboard()
	}
	launcher.StartCrons(handle, provider, legacySubscriptions(binding))
	defer journal.BeginStop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-rt.Context().Done():
		return hubRobotRuntimeError(rt, accountID)
	case err := <-failures:
		return err
	case err := <-installation.Errors():
		return err
	case <-installation.Done():
		return hubRobotRuntimeError(rt, accountID)
	}
}
