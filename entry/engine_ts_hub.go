package entry

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	datalive "github.com/banbox/banbot/data/live"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

func timeSeriesUsesHub(spec *config.Spec, accounts []string) bool {
	for _, account := range accounts {
		provider, _ := accountExecutionFields(spec.View(), account)["live_provider"].(string)
		if provider == "" || provider == "banexg" || provider == "hub" {
			return true
		}
	}
	return false
}

func robotTSHubBridge(snapshot *config.Spec, binding FactorLiveBinding, client *hub.HubClient) (*biz.HubOrderBridgeConfig, error) {
	if snapshot == nil || client == nil || binding.TS == nil || binding.TS.Bridge == nil {
		return nil, errors.New("time-series execution: Hub client and explicit strategy bridge required")
	}
	var strategies []string
	for _, strategy := range binding.TS.Bridge.Strategies {
		strategies = append(strategies, string(strategy.ID))
	}
	slices.Sort(strategies)
	identity := fmt.Sprintf("%s/%s/%s/%q", binding.Account.VenueSessionIdentity, binding.Account.Account, binding.Account.SettlementDomain, strategies)
	path := filepath.Join(snapshot.DataDir(), "execution", "robots", fmt.Sprintf("ts-%x.json", sha256.Sum256([]byte(identity))))
	return &biz.HubOrderBridgeConfig{Client: client, Account: binding.Account, Bridge: *binding.TS.Bridge, Refused: binding.refused, WriterID: fmt.Sprintf("ts-%x", sha256.Sum256([]byte(path))), StatePath: path}, nil
}

func hubRobotRuntimeError(rt *runtimepkg.Runtime, account string) error {
	// a panic in a runtime goroutine (lifecycle.Go) cancels the runtime with its error: the run returns it
	if fault := rt.Core.Fault(); fault != nil {
		return fault
	}
	if manager, ok := biz.GetOdMgr(rt.Trading, account).(*orders.TSOrderMgr); ok {
		if err := manager.LastError(); err != nil {
			return err
		}
	}
	return rt.Context().Err()
}

// runTimeSeriesHubAccount runs one Hub-owned time-series robot: assemble the launch, start it, run the loop.
func (s *explicitEntrySession) runTimeSeriesHubAccount(ctx context.Context, snapshot *config.Spec, c runner.Config, binding FactorLiveBinding, client *hub.HubClient, startup runtimepkg.ShellStartupFunc) (result error) {
	journal := s.openRobotLifecycle(snapshot, binding.Account)
	defer finishRobotLifecycle(journal, &result)
	robot, err := s.timeSeriesHubRobot(ctx, snapshot, c, &binding, client, journal, startup)
	if err != nil {
		return err
	}
	launcher := s.liveLauncher(TopologyHub)
	handle, err := launcher.Open(ctx, robot)
	if err != nil {
		return err
	}
	defer handle.Shutdown()
	installation, err := installTimeSeriesData(launcher, handle, &binding)
	if err != nil {
		return err
	}
	defer func() { installation.Stop(); result = errors.Join(result, installation.Join()) }()
	defer journal.BeginStop()
	s.markStarted()
	return unmanagedPositions(handle.Runtime, c.AccountID, waitTimeSeriesHub(ctx, handle.Runtime, installation, c.AccountID))
}

// timeSeriesHubRobot assembles the launch of a Hub time-series robot: public market data and the Hub order
// bridge only. The SDK has public capabilities only; private account lifecycle stays behind the Hub socket, so no
// SharedExecution owner is created.
func (s *explicitEntrySession) timeSeriesHubRobot(ctx context.Context, snapshot *config.Spec, c runner.Config, binding *FactorLiveBinding, client *hub.HubClient, journal *lifecycle.Journal, startup runtimepkg.ShellStartupFunc) (LiveRobot, error) {
	bridge, err := robotTSHubBridge(snapshot, *binding, client)
	if err != nil {
		return LiveRobot{}, err
	}
	venue, venueErr := s.bindingVenue(snapshot.View(), binding, c.AccountID)
	if venueErr != nil {
		return LiveRobot{}, venueErr
	}
	catalog, err := bindingCatalog(binding)
	if err != nil {
		return LiveRobot{}, err
	}
	sourceOptions, err := factorSourcePlanOptions(s.runSpec.View().Data)
	if err != nil {
		return LiveRobot{}, err
	}
	cfg := s.liveAccountConfig(snapshot, c.AccountID)
	options := s.liveRuntimeOptions(ctx, snapshot, cfg, venue, catalog, sourceOptions)
	options.HubMarketData, options.HubOrderBridge = true, bridge
	return LiveRobot{Account: c.AccountID, Snapshot: snapshot, Options: options, Symbols: binding.Symbols, Journal: journal,
		LifecycleOwner: client.LifecycleReader(binding.Account), Startup: startup, BindJobs: tsJobsBinder(binding)}, nil
}

// installTimeSeriesData starts the market data of a started time-series robot: the live provider, its
// subscription installation and the maintenance jobs. The caller stops and joins the installation.
func installTimeSeriesData(launcher *Launcher, handle *LiveHandle, binding *FactorLiveBinding) (*datalive.SubscriptionInstallation, error) {
	rt := handle.Runtime
	// NewFactorLiveProvider returns *errs.Error: assigning it to the function's
	// error variable would turn a nil pointer into a non-nil error and end the
	// robot with an empty error right after startup.
	provider, providerErr := rt.NewFactorLiveProvider(func(*orm.DataSeries) {}, nil)
	if providerErr != nil {
		return nil, providerErr
	}
	installation, err := rt.InstallTimeSeriesLive(provider)
	if err != nil {
		return nil, err
	}
	launcher.StartCrons(handle, provider, binding.TS.Subscriptions)
	return installation, nil
}

// waitTimeSeriesHub ends with the context, the runtime or the market data subscription of a Hub robot.
func waitTimeSeriesHub(ctx context.Context, rt *runtimepkg.Runtime, installation *datalive.SubscriptionInstallation, account string) error {
	select {
	case <-ctx.Done():
	case <-rt.Context().Done():
	case err := <-installation.Errors():
		log.Warn("time-series robot stopping: market data subscription ended", zap.String("account", account), zap.Error(err))
		return err
	}
	// Parent cancellation can make both contexts ready. Check the order
	// manager in either case and let the deferred subscription join report
	// any producer failure that raced with shutdown.
	err := hubRobotRuntimeError(rt, account)
	if err == nil || err == context.Canceled {
		if cause := context.Cause(ctx); cause != nil {
			err = cause
			if err == context.Canceled {
				err = nil
			}
		}
	}
	log.Warn("time-series robot stopping: context ended", zap.String("account", account), zap.Error(err), zap.NamedError("cause", context.Cause(rt.Context())))
	return err
}
