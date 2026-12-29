package entry

import (
	"context"
	"maps"
	"os"
	"slices"
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/web/workspace/deploy"
)

// inspectManagedPaper uses the trade command's pure validation, the developer
// data runtime, and the read side of the selected paper Hub accounts (one per trade venue of the deployment).
func inspectManagedPaper(deps *data.RuntimeDeps) func(context.Context, *config.Spec, []string) []deploy.Check {
	return func(ctx context.Context, spec *config.Spec, accounts []string) []deploy.Check {
		checks := make([]deploy.Check, 0, 4+3*len(accounts))
		tag := ""
		check := func(area, code string, pass bool) {
			status := "fail"
			if pass {
				status = "pass"
			}
			checks = append(checks, deploy.Check{Area: area, Code: code, Status: status, Account: tag})
		}
		u := spec.View()
		if u.Env != core.RunEnvDryRun || !slices.Equal(spec.Engines(), []string{config.EngineTimeSeries}) ||
			len(accounts) == 0 || len(u.Accounts) != len(accounts) || len(u.Markets) == 0 {
			check("config", "deploy_paper_execution", false)
			return checks
		}
		for _, account := range accounts {
			if u.Accounts[account] == nil {
				check("config", "deploy_paper_execution", false)
				return checks
			}
		}
		configs, err := buildTimeSeriesLiveConfigs(spec)
		executionOK := err == nil && len(configs) == len(accounts) && timeSeriesUsesHub(spec, accounts)
		for _, account := range accounts {
			_, found := configs[account]
			executionOK = executionOK && found
		}
		check("config", "deploy_paper_execution", executionOK)
		if !executionOK {
			return checks
		}
		_, conn, dbErr := deps.Storage.Conn(ctx)
		dbOK := dbErr == nil
		if dbOK {
			dbOK = conn.Conn().Ping(ctx) == nil
			conn.Release()
		}
		check("data", "deploy_database", dbOK)
		if len(accounts) > 1 {
			defer func() { tag = "" }()
		}
		for _, account := range accounts {
			if len(accounts) > 1 {
				tag = account
			}
			inspectManagedAccount(ctx, deps, spec, u, configs[account], account, check)
		}
		return checks
	}
}

// inspectManagedAccount runs the market-symbol, Hub and quote checks of one paper account of the deployment.
func inspectManagedAccount(ctx context.Context, deps *data.RuntimeDeps, spec *config.Spec, u *config.Config, c runner.Config, account string, check func(area, code string, pass bool)) {
	// Validate against the public metadata already loaded by this dev node.
	// No exchange orders, credentials, or subscription changes are needed.
	sids := make([]int32, 0, len(c.Snapshot.SIDMap))
	for sid := range c.Snapshot.SIDMap {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	// the deployed account trades the markets of its own broker among the dev node's markets
	venue, venueErr := resolveAccountVenue(u, deps.Markets, account)
	marketsOK := venueErr == nil
	var binding FactorLiveBinding
	if marketsOK {
		var bindErr error
		binding, bindErr = robotPublicBinding(ctx, venue, deps.Markets,
			config.NewSpecWithDirs(u, deps.Config.DataDir(), deps.Config.StrategyDir(), spec.Location()), &c, nil)
		marketsOK = bindErr == nil
	}
	check("data", "deploy_market_symbols", marketsOK)
	if !marketsOK {
		check("account", "deploy_paper_hub", false)
		return
	}
	// Without a written hub_socket the managed robot hosts its own Hub in-process and registers the
	// account itself: there is no running Hub to probe.
	if !hubSocketConfigured(spec, slices.Sorted(maps.Keys(u.Accounts))) {
		return
	}
	socket, err := robotHubSocket(spec, account, deps.Config.DataDir())
	if err != nil {
		check("account", "deploy_paper_hub", false)
		return
	}
	info, err := os.Stat(socket)
	if err != nil || info.Mode()&os.ModeSocket == 0 {
		check("account", "deploy_paper_hub", false)
		return
	}
	client := hub.NewHubClient(socket)
	defer client.Close()
	key := binding.Account
	status, err := client.DashboardStatus(ctx, key, 0)
	check("account", "deploy_paper_hub", err == nil && status.Ready)
	if err == nil && status.Ready && len(sids) > 0 {
		// One observed quote is a bounded probe. The robot validates the
		// complete set of subscriptions and warmup data on startup.
		quote, err := client.VisibleQuote(ctx, key, c.Execution.Instruments[sids[0]].ID)
		check("data", "deploy_hub_quote", err == nil && quote.Bid.IsPositive() && quote.Ask.GreaterThanOrEqual(quote.Bid))
	}
}
