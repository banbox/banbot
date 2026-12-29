package entry

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// RunHub hosts public market data and request-owned execution accounts. socket is the private local execution
// socket ("" = <datadir>/execution/hub.sock).
func RunHub(p Process, socket string) *errs.Error { return runHubWith(p, socket, nil) }

// publicHubSnapshot deliberately does not inherit account credentials or
// arbitrary SDK options from hub YAML. Private clients are request-owned.
func publicHubSnapshot(snapshot *config.Spec) (*config.Spec, error) {
	if snapshot == nil || snapshot.View() == nil {
		return nil, errors.New("hub: configuration is required")
	}
	cfg := snapshot.View()
	if !core.RealEnv(cfg.Env) && cfg.Env != core.RunEnvDryRun {
		return nil, errors.New("hub: only prod, test and dry_run environments are supported; backtests execute in process")
	}
	if len(cfg.Markets) == 0 {
		return nil, errors.New("hub: `markets` is required")
	}
	return snapshot.Derive(func(public *config.Config) {
		public.Accounts = nil
		public.Venues = nil
		for _, market := range public.Markets {
			if market != nil {
				market.Options = nil
			}
		}
		public.Policies = nil
	}), nil
}

func runHubWith(p Process, socket string, startup dataspider.SpiderStartupFunc) (result *errs.Error) {
	p.Load = LiveLoadOptions(p.Load)
	session, original, err := openExplicitEntrySession(p, "hub")
	if err != nil {
		return err
	}
	defer session.close()
	return serveHub(session, original, hubServe{Socket: socket, Startup: startup})
}

// hubServe are the inputs of one Hub host besides its session.
type hubServe struct {
	// Socket is the private execution socket ("" = <datadir>/execution/hub.sock).
	Socket string
	// SpiderAddr overrides the public market data listener (spider_addr); port 0 picks a free port.
	SpiderAddr string
	Startup    dataspider.SpiderStartupFunc
	// Accounts, when not nil, are the accounts of the one run this Hub is hosted for: recovery records of other runs
	// of the data directory are neither logged nor served. nil (`bot hub`) reports the whole manifest.
	Accounts []string
	// Ready is called once with the bound socket and spider address when the Hub accepts robots.
	Ready func(socket, spiderAddr string)
	// NewVenue replaces the broker registry of the account venues (tests).
	NewVenue func(string, map[string]interface{}) (banexg.Venue, *errs.Error)
	// OnPaper sees the paper venue of each dry_run account as it is built (tests inject faults into it).
	OnPaper func(*venue.PaperAdapter)
	// OnFailure receives the reason of every refused robot operation (besides the private log).
	OnFailure func(operation string, err error)
}

// serveHub is the Hub host: public market data (the spider), the request-owned execution accounts behind the
// private socket and the market feeds of their paper/live venues, until the session's context ends. `bot hub` runs
// it as a process; a plain `bot trade` runs the same function in-process (hub_inprocess.go).
func serveHub(session *explicitEntrySession, original *config.Spec, opts hubServe) (result *errs.Error) {
	socket, startup := opts.Socket, opts.Startup
	snapshot, publicErr := publicHubSnapshot(original)
	if publicErr != nil {
		return errs.New(core.ErrBadConfig, publicErr)
	}
	// Data mode avoids constructing the retired live sender for a public miner.
	rt, err := session.newRuntime(snapshot, core.RunModeData, btime.UTCStamp())
	if err != nil {
		return err
	}
	defer func() { rt.Shutdown() }()
	runtimeFactory := dataspider.SpiderRuntimeFactory(func(ctx context.Context, name, market string) (*data.RuntimeDeps, func(), *errs.Error) {
		return session.identityRuntime(ctx, rt, snapshot, name, market)
	})
	root := filepath.Join(snapshot.DataDir(), "execution")
	if err := os.MkdirAll(root, 0700); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if socket == "" {
		socket = filepath.Join(root, "hub.sock")
	}
	// Without execution.sender_lease_dir the leases live under the Hub's own execution directory, the default of an
	// embedded account owner of the same data directory too (DefaultSenderLeaseDirName).
	leaseDir := filepath.Join(root, DefaultSenderLeaseDirName)
	if abs, absErr := filepath.Abs(leaseDir); absErr == nil {
		leaseDir = abs
	}
	if configured, _ := session.runSpec.View().Execution["sender_lease_dir"].(string); configured != "" {
		var pathErr error
		leaseDir, pathErr = session.runSpec.ResolvePath("execution.sender_lease_dir")
		if pathErr != nil {
			return errs.New(core.ErrBadConfig, pathErr)
		}
	}
	feeds := newHubFeedHost()
	private, hubErr := hub.NewHubWithRecovery(feeds.factory(newHubAccountFactoryWith(root, leaseDir, session.netDisable, session.noLifecycle, opts.NewVenue, opts.OnPaper), root), filepath.Join(root, "accounts.json"))
	if hubErr != nil {
		return errs.New(core.ErrRunTime, hubErr)
	}
	private.SetMoneyScales(func(ctx context.Context, key ledger.AccountKey) (store.MoneyScales, error) {
		return ledgerMoneyScales(ctx, hubLedgerPath(root, key))
	})
	private.SetPendingFeedAdmission(func(ctx context.Context, binding hub.HubPendingFeed) error {
		return feeds.admit(ctx, private, binding)
	})
	defer func() {
		feeds.close()
		if closeErr := private.Close(); closeErr != nil {
			if result != nil {
				closeErr = errors.Join(result, closeErr)
			}
			result = errs.New(core.ErrRunTime, closeErr)
		}
	}()
	if opts.Accounts != nil {
		private.ScopeRecovery(opts.Accounts)
	}
	statuses, statusErr := private.RecoveryStatuses(rt.Context())
	if statusErr != nil {
		return errs.New(core.ErrRunTime, statusErr)
	}
	for _, status := range statuses {
		fields := []zap.Field{zap.Any("account", status.Account), zap.String("environment", status.Env), zap.String("state", status.State)}
		if status.Env == core.RunEnvDryRun { // a paper account has no credentials and nothing at a venue
			log.Info("hub knows a dry_run account from before; it becomes active when its robot connects", fields...)
			continue
		}
		if opts.Accounts != nil {
			// The hosting run registers its accounts right after: expected on every restart.
			log.Info("hub account of an earlier run; local protection starts once this run registers it", fields...)
			continue
		}
		log.Warn("hub account requires reauthentication; local protection is NOT active", fields...)
	}
	server, listenErr := hub.ListenHubUnix(socket, private)
	if listenErr != nil {
		return errs.New(core.ErrRunTime, listenErr)
	}
	// Robots only learn that an operation failed; the reason stays in this
	// host's private log.
	server.SetErrorObserver(func(path string, err error) {
		log.Warn("hub operation failed", zap.String("operation", path), zap.Error(err))
		if opts.OnFailure != nil {
			opts.OnFailure(path, err)
		}
	})
	defer func() {
		if closeErr := server.Close(); closeErr != nil {
			if result != nil {
				closeErr = errors.Join(result, closeErr)
			}
			result = errs.New(core.ErrRunTime, closeErr)
		}
	}()
	addr := opts.SpiderAddr
	if addr == "" {
		addr = snapshot.View().SpiderAddr
	}
	if addr == "" {
		addr = "127.0.0.1:6789"
	}
	hubStartup := func(ctx context.Context, spider *dataspider.LiveSpider) error {
		if startup != nil {
			if err := startup(ctx, spider); err != nil {
				return err
			}
		}
		return feeds.start(ctx, spider, private)
	}
	var listening func(string)
	if opts.Ready != nil {
		listening = func(bound string) { opts.Ready(socket, bound) }
	}
	return dataspider.RunLiveSpiderListening(rt.Context(), addr, rt.DataDeps(), runtimeFactory, hubStartup, listening)
}
