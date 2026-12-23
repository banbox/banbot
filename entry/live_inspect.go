package entry

import (
	"errors"
	"fmt"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/defs"
	rpc "github.com/banbox/banbot/notify/channel"
)

// LiveInspection is the outcome of InspectLiveRunSpec: what a `trade` run of the configuration would plan, and
// every problem found without a network or a database.
type LiveInspection struct {
	Engines  []string
	Accounts []string
	Venues   []string
	Topology Topology
	// Strategies is the number of run policies.
	Strategies int
	// Execution is the effective execution declaration of every account of a standalone time-series run, derived
	// from the bot configuration (inspectTimeSeriesExecution).
	Execution []LiveExecution
	Problems  []config.Issue
}

// Failed reports whether a problem of error severity was found.
func (r *LiveInspection) Failed() bool {
	return slices.ContainsFunc(r.Problems, func(p config.Issue) bool { return p.Severity == config.SeverityError })
}

// InspectLiveRunSpec is the static pre-flight of `trade`: everything a live start decides before it opens a
// venue session, a database or a lease, evaluated on an already normalized RunSpec.
//
//  1. The run plan (NewRunPlan): live env, engine routes, accounts of the policies, topology.
//  2. The strategies the binary must hold: registered time-series names, factor definitions and the
//     resource-free factor live plan (planFactorLiveRun). InspectOptions.SkipStrategyNames leaves this out.
//     A standalone time-series run also resolves the execution declaration of every account from the bot
//     configuration (inspectTimeSeriesExecution) and reports each problem as its own issue.
//  3. In prod and test every traded account carries the credential fields its broker requires (config.CheckCredentials).
//  4. The API access settings and roles (Config.LiveAccessIssues) and the notification channels
//     (rpc.CheckChannels).
//
// What needs the network (credential validity, trade permission, position and margin mode, balances) is the
// account check (preflight.CheckAccount, `tool check-account`), not part of this.
func InspectLiveRunSpec(spec *config.Spec, opts InspectOptions) *LiveInspection {
	res := &LiveInspection{Engines: []string{}, Accounts: []string{}, Venues: []string{}, Problems: []config.Issue{}}
	if spec == nil || spec.View() == nil {
		res.Problems = append(res.Problems, *config.NewIssue(config.CodeLivePlanInvalid, "", "a configuration is required"))
		return res
	}
	u := spec.View()
	res.Engines, res.Strategies = spec.Engines(), len(u.Policies)
	if len(u.Policies) == 0 {
		res.Problems = append(res.Problems, *config.NewIssue("run_policy_required", "run_policy", "run_policy is required"))
		return res
	}
	plan, err := NewRunPlan(spec, CommandTrade)
	if err != nil {
		res.Problems = append(res.Problems, livePlanIssues(err)...)
		return res
	}
	res.Accounts, res.Venues, res.Topology = plan.Accounts, plan.Venues, plan.Topology
	if !opts.SkipStrategyNames {
		if err := validateBacktestStrategyNames(spec, nil); err != nil {
			res.Problems = append(res.Problems, livePlanIssues(err)...)
		}
	}
	var execIssues []config.Issue
	res.Execution, execIssues = inspectTimeSeriesExecution(spec, plan)
	res.Problems = append(res.Problems, execIssues...)
	res.Problems = append(res.Problems, inspectFactorLive(spec, plan, opts)...)
	res.Problems = append(res.Problems, liveCredentialIssues(u, plan.Accounts)...)
	res.Problems = append(res.Problems, u.LiveAccessIssues()...)
	res.Problems = append(res.Problems, rpc.CheckChannels(u)...)
	res.Problems = append(res.Problems, inspectVenueBinding(u, plan)...)
	return res
}

// inspectFactorLive runs the resource-free part of a factor live start: the strategy configs and the live plan.
func inspectFactorLive(spec *config.Spec, plan RunPlan, opts InspectOptions) []config.Issue {
	if !slices.Contains(plan.Engines, config.EngineFactor) {
		return nil
	}
	configs, err := buildFactorConfigs(spec, runner.Trade)
	if err != nil {
		if errors.Is(err, defs.ErrUnregisteredDefinition) {
			if opts.SkipStrategyNames {
				return []config.Issue{{Code: "factor_definition_not_checked", Message: "A factor definition is not registered in this binary; the factor rules behind it were not checked.", Severity: config.SeverityWarning}}
			}
			err = badConfigIssue(config.NewIssue(CodeDefinitionNotFound, "run_policy.factor.definition", "%s (build and run the strategy project that registers it)", err.Error()))
		}
		return livePlanIssues(err)
	}
	if _, err = planFactorLiveRun(RunOptions{}, spec, configs, ""); err != nil {
		return livePlanIssues(err)
	}
	return nil
}

// liveCredentialIssues requires, in prod and test, the credential fields of the broker of every traded account,
// from the block of the run's environment (`accounts.<name>.prod` or `.test`: a prod key is never read for a test
// run, nor the reverse). A dry_run account trades on the paper ledger and holds none.
func liveCredentialIssues(u *config.Config, accounts []string) []config.Issue {
	if !core.RealEnv(u.Env) {
		return nil
	}
	var issues []config.Issue
	for _, name := range accounts {
		field := "accounts." + name + "." + u.Env
		binding, issue := u.BindAccount(name)
		if issue != nil {
			// the binding problem is reported once, by inspectVenueBinding
			continue
		}
		broker := binding.Venue
		secret := u.Accounts[name].Secret(broker, u.Env)
		if secret.Empty() {
			issues = append(issues, *config.NewIssue(config.CodeAccountCredentials, field, "account %s has no %s credentials for venue %s", name, envNoun(u.Env), broker))
		} else if err := config.CheckCredentials(broker, secret); err != nil {
			issues = append(issues, *config.NewIssue(config.CodeAccountCredentials, field, "%s", err.Error()))
		}
	}
	return issues
}

// envNoun names a real environment in a credential message: "production" or "TESTNET".
func envNoun(env string) string {
	if env == core.RunEnvTest {
		return config.TestnetMarker
	}
	return "production"
}

// livePlanIssues types a refusal of the run plan: a typed issue as it is, a run-plan rule under its rule name,
// anything else as live_plan_invalid with the redacted text.
func livePlanIssues(err error) []config.Issue {
	if issues := config.IssuesOf(err); len(issues) > 0 {
		return issues
	}
	var rule *config.RunPlanError
	if errors.As(err, &rule) {
		return []config.Issue{*config.NewIssue(string(rule.Rule), "", "%s", rule.Msg)}
	}
	return []config.Issue{*config.NewIssue(config.CodeLivePlanInvalid, "", "%s", fmt.Sprint(err))}
}
