package entry

import (
	"maps"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
)

// decimalOf renders a configured amount as the decimal the ledger will hold.
func decimalOf(v float64) string { return dnum.NewFromFloat(v).String() }

// LiveExecution is the effective execution declaration of one time-series account as `trade` will use it, for
// `tool validate-config --for live --json` (`execution[]`). It is computed by the same function the live start
// runs (resolveTSExecution), so what is shown is what is enforced. No credential and no secret is part of it.
// Paths below the data directory are shown relative to it.
type LiveExecution struct {
	Account string `json:"account"`
	// Topology is "hub" (a Hub owns the account) or "embedded" (this process owns it through a registered
	// live_provider). Hub is the Hub mode of a "hub" topology: "in_process" (no hub_socket configured: `trade`
	// hosts the Hub itself) or "external" (HubSocket names the socket of a running `bot hub`).
	Topology  string `json:"topology"`
	Hub       string `json:"hub,omitempty"`
	HubSocket string `json:"hub_socket,omitempty"`
	// SettlementCurrency is the account's one currency; Capital is wallet_amounts of it.
	SettlementCurrency string `json:"settlement_currency"`
	Capital            string `json:"capital"`
	// Leverage is the leverage the derived caps assume (the declared one, else 1). FullyPaid is set for an account
	// that trades fully paid instruments (spot): its Leverage is 1 whatever `leverage` says, and
	// Sources["leverage"] is "not_applicable" when a leverage is declared.
	Leverage           int    `json:"leverage"`
	FullyPaid          bool   `json:"fully_paid,omitempty"`
	MarginRate         string `json:"margin_rate"`
	MaxAccountMargin   string `json:"max_account_margin"`
	MaxVirtualGross    string `json:"max_virtual_gross"`
	StrategyGrossLimit string `json:"strategy_gross_limit"`
	// FundingPolicy is the policy the account will run with as far as the pairs tell (settled finally at start from
	// the venue's instruments); see Sources["funding_policy"].
	FundingPolicy string `json:"funding_policy"`
	// Store is the ledger file of an embedded account. A Hub keeps the ledger of each account under
	// <datadir>/execution/<hash of the account key>/ (chosen by the host), so it is empty for a "hub" topology.
	Store          string           `json:"store,omitempty"`
	SenderLeaseDir string           `json:"sender_lease_dir"`
	Instruments    []LiveInstrument `json:"instruments"`
	// Sources says per key whether the value is written in the configuration ("config") or derived by the engine
	// ("derived"); instruments may be "config+derived"; leverage may be "not_applicable" (see FullyPaid).
	Sources map[string]string `json:"sources"`
	// Registration compares the registered declaration of the account with this configuration (Hub accounts); see
	// LiveRegistration.
	Registration *LiveRegistration `json:"registration,omitempty"`
}

// LiveInstrument is one instrument of a LiveExecution. SID is the declared catalog SID; a derived instrument has
// none (the runtime catalog assigns it).
type LiveInstrument struct {
	ID     string `json:"id"`
	SID    int32  `json:"sid,omitempty"`
	Source string `json:"source"`
}

// inspectTimeSeriesExecution resolves the execution declaration of every account of a standalone time-series run and
// reports each statically checkable problem as its own typed issue. It is a no-op for runs with a factor engine
// (their account declarations come from the factor configuration).
func inspectTimeSeriesExecution(spec *config.Spec, plan RunPlan) ([]LiveExecution, []config.Issue) {
	if len(plan.Engines) != 1 || plan.Engines[0] != config.EngineTimeSeries {
		return nil, nil
	}
	u := spec.View()
	decls, byAccount, err := resolveTimeSeriesAccounts(spec)
	if err != nil {
		return nil, livePlanIssues(err)
	}
	var result []LiveExecution
	for _, account := range slices.Sorted(maps.Keys(decls)) {
		// an account with a problem has no complete declaration to show
		if len(byAccount[account]) == 0 {
			result = append(result, liveExecution(spec, u, plan, decls[account]))
		}
	}
	return result, flattenIssues(byAccount)
}

// liveExecution renders one resolved declaration.
func liveExecution(spec *config.Spec, u *config.Config, plan RunPlan, d *tsExecutionDecl) LiveExecution {
	funding, fundingSource := d.PredictedFunding(u.Env)
	d.Sources["funding_policy"] = fundingSource
	e := d.Execution
	out := LiveExecution{
		Account: d.Account, Topology: string(plan.Topology),
		SettlementCurrency: d.Settlement, Capital: decimalOf(d.Capital), Leverage: d.Leverage, FullyPaid: d.FullyPaid,
		MarginRate: e.MarginRate.String(), MaxAccountMargin: e.MaxAccountMargin.String(), MaxVirtualGross: e.MaxVirtualGross.String(), StrategyGrossLimit: e.StrategyGrossLimit.String(),
		FundingPolicy:  funding,
		SenderLeaseDir: relativeToDataDir(spec.DataDir(), e.SenderLeaseDir),
		Instruments:    []LiveInstrument{}, Sources: d.Sources,
	}
	if plan.Topology == TopologyHub {
		out.Hub = HubModeInProcess
		if hubSocketConfigured(spec, []string{d.Account}) {
			out.Hub = HubModeExternal
			if socket, err := robotHubSocket(spec, d.Account, spec.DataDir()); err == nil {
				out.HubSocket = relativeToDataDir(spec.DataDir(), socket)
			}
		}
		out.Registration = inspectRegistration(spec, d, out.Hub)
	} else {
		out.Store = relativeToDataDir(spec.DataDir(), e.StorePath)
		out.Registration = &LiveRegistration{SchemaVersion: LiveRegistrationSchemaVersion, Status: RegistrationStatusEmbedded, Reason: "an embedded account keeps the baseline of its ledger: a changed declaration needs a new ledger store"}
	}
	for _, unit := range d.Instruments {
		item := LiveInstrument{ID: unit.ID, SID: unit.SID, Source: SourceConfig}
		if unit.Derived {
			item.SID, item.Source = 0, SourceDerived
		}
		out.Instruments = append(out.Instruments, item)
	}
	return out
}

// relativeToDataDir shows a path below the data directory relative to it, any other path as it is.
func relativeToDataDir(dataDir, path string) string {
	if dataDir == "" || path == "" {
		return path
	}
	base, err := filepath.Abs(dataDir)
	if err != nil {
		return path
	}
	if rel, err := filepath.Rel(base, path); err == nil && rel != "." && !strings.HasPrefix(rel, "..") {
		return filepath.ToSlash(rel)
	}
	return path
}
