package tool

import (
	"errors"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/entry/preflight"
	"github.com/spf13/cobra"
)

// CheckAccountSchemaVersion is the schema_version of the `tool check-account --json` data.
const CheckAccountSchemaVersion = preflight.AccountCheckSchemaVersion

// NewCheckAccount is `tool check-account`: it checks the tradable accounts of a configuration against their venues
// with the credentials of the configuration env, or of --env prod|test (credentials valid, trade permission, position and margin mode, balances: the
// check a live start runs) without placing or cancelling anything. Every account is checked on each market type the
// configuration binds to it, or on those of --type (names, or all for every type whose account the venue reads),
// each reported on its own. It opens no database and takes no account lease, so it can run beside the live bot of
// the same account.
func NewCheckAccount() *cobra.Command {
	cmd := &cobra.Command{Use: "check-account", Short: "check the tradable accounts of a configuration against their venues, read-only", Args: cobra.NoArgs}
	var load config.LoadOptions
	var source cmdkit.ConfigSourceFlags
	var account, env, ledgerExists string
	var types []string
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&load.ConfigData, "config-data", "", "inline YAML config")
	cmd.Flags().StringVar(&account, "account", "", "check only this account (default: every tradable account)")
	cmd.Flags().StringSliceVar(&types, "type", nil, "venue market types every account is checked on, each reported separately: spot, margin, linear, inverse, option (repeatable or comma separated), or all for every type whose account the venue reads (default: the types of the markets the configuration binds to the account)")
	cmd.Flags().StringVar(&env, "env", "", "environment whose credentials are checked: prod or test (testnet); default follows the configuration env (dry_run accounts have no credentials and are skipped)")
	cmd.Flags().StringVar(&ledgerExists, "ledger-exists", "", "state whether the accounts' execution ledgers already exist (true or false) instead of looking under the data directory: for a check that runs on another machine than the bot (capital_issue.ledger_source reports flag or datadir); default: decide from the data directory")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		load.DataDir, load.Configs, load.NoDefault = source.DataDir, config.ArrString(source.Configs), source.NoDefault
		load.Env = source.Env()
		if env != "" && env != "prod" && env != "test" {
			return nil, cmdkit.Fail("invalid_arguments", "--env must be prod or test.")
		}
		load.TimeRangeOptional = true
		opts := preflight.AccountsOptions{Account: account, Env: env, MarketTypes: types}
		if cmd.Flags().Changed("ledger-exists") {
			if ledgerExists != "true" && ledgerExists != "false" {
				return nil, cmdkit.Fail("invalid_arguments", "--ledger-exists must be true or false.")
			}
			exists := ledgerExists == "true"
			opts.LedgerExists, opts.LedgerSource = func(string) bool { return exists }, preflight.LedgerSourceFlag
		}
		report, err := entry.CheckAccounts(cmd.Context(), &load, opts)
		if err != nil {
			return nil, checkAccountFailure(err)
		}
		if !report.OK {
			// the report is the result; exit 2 like every JSON query whose subject failed its check
			return report, cmdkit.QueryExit{Code: 2}
		}
		return report, nil
	})
	return cmd
}

// checkAccountFailure types an error that stopped the check before any account was judged. Venue and parser
// texts can quote credentials, so a configuration problem keeps its typed issues and anything else a fixed text.
func checkAccountFailure(err error) error {
	if errors.Is(err, preflight.ErrUnknownAccount) {
		return cmdkit.Fail("invalid_arguments", "--account names no tradable account of the configuration.")
	}
	if errors.Is(err, preflight.ErrUnknownMarketType) {
		return cmdkit.Fail("invalid_arguments", "--type takes spot, margin, linear, inverse or option (repeatable), or all on its own.")
	}
	if issues := config.IssuesOf(err); len(issues) > 0 {
		return cmdkit.Fail(issues[0].Code, issues[0].Message)
	}
	return cmdkit.Fail("check_failed", "The accounts could not be checked: the configuration or the venue sessions could not be opened.")
}
