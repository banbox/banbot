package entry

import (
	"context"
	"os"
	"slices"
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/web/workspace/deploy"
)

// inspectManagedPaper uses the trade command's pure validation, the developer
// data runtime, and the read side of the selected paper Hub account.
func inspectManagedPaper(deps *data.RuntimeDeps) func(context.Context, *config.RunSpec, string) []deploy.Check {
	return func(ctx context.Context, spec *config.RunSpec, account string) []deploy.Check {
		checks := make([]deploy.Check, 0, 6)
		check := func(area, code string, pass bool) {
			status := "fail"
			if pass {
				status = "pass"
			}
			checks = append(checks, deploy.Check{Area: area, Code: code, Status: status})
		}
		u := spec.Config()
		if u.Root.Env != core.RunEnvDryRun || !slices.Equal(spec.Engines(), []string{config.EngineTimeSeries}) ||
			len(u.Root.Accounts) != 1 || u.Root.Accounts[account] == nil || len(u.Root.Markets) == 0 {
			check("config", "deploy_paper_execution", false)
			return checks
		}
		configs, err := buildTimeSeriesLiveConfigs(spec)
		c, found := configs[account]
		check("config", "deploy_paper_execution", err == nil && found && len(configs) == 1 && timeSeriesUsesHub(spec, []string{account}))
		if checks[0].Status == "fail" {
			return checks
		}
		_, conn, dbErr := deps.Storage.Conn(ctx)
		dbOK := dbErr == nil
		if dbOK {
			dbOK = conn.Conn().Ping(ctx) == nil
			conn.Release()
		}
		check("data", "deploy_database", dbOK)
		// Validate against the public metadata already loaded by this dev node.
		// No exchange orders, credentials, or subscription changes are needed.
		sids := make([]int32, 0, len(c.Snapshot.SIDMap))
		for sid := range c.Snapshot.SIDMap {
			sids = append(sids, sid)
		}
		sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
		// the deployed account trades the markets of its own broker among the dev node's markets
		venue, venueErr := resolveAccountVenue(u.Root, deps.Markets, account)
		marketsOK := venueErr == nil
		var binding FactorLiveBinding
		if marketsOK {
			var bindErr error
			binding, bindErr = robotPublicBinding(ctx, venue, deps.Markets,
				config.NewSnapshotWithDirs(u.Root, deps.Config.DataDir, deps.Config.StrategyDir, spec.Location()), &c)
			marketsOK = bindErr == nil
		}
		check("data", "deploy_market_symbols", marketsOK)
		if !marketsOK {
			check("account", "deploy_paper_hub", false)
			return checks
		}
		socket, err := robotHubSocket(spec, account, deps.Config.DataDir)
		if err != nil {
			check("account", "deploy_paper_hub", false)
			return checks
		}
		info, err := os.Stat(socket)
		if err != nil || info.Mode()&os.ModeSocket == 0 {
			check("account", "deploy_paper_hub", false)
			return checks
		}
		client := execution.NewHubClient(socket)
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
		return checks
	}
}
