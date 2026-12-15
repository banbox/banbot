package tool

import (
	"errors"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/entry/preflight"
	"github.com/banbox/banexg/errs"
	"github.com/spf13/cobra"
)

// PositionModeSchemaVersion is the schema_version of the `tool position-mode --json` data.
const PositionModeSchemaVersion = 1

type positionModeData struct {
	SchemaVersion int                            `json:"schema_version"`
	Switched      []preflight.PositionModeSwitch `json:"switched"`
}

// NewPositionMode is `tool position-mode`: it switches the exchange account's position mode (one-way or hedge)
// when no robot runs to host the Dashboard action, typically after the start gate refused the account's mode.
// It is an explicit command, never run by the bot itself, and takes the account lease a running bot holds: while
// one runs it fails with account_in_use (a running bot is switched from its Dashboard). The venue refuses while
// the account has positions or open orders.
func NewPositionMode() *cobra.Command {
	cmd := &cobra.Command{Use: "position-mode", Short: "switch the exchange account to one-way or hedge position mode (explicit, bot stopped)", Args: cobra.NoArgs}
	var load config.LoadOptions
	var source cmdkit.ConfigSourceFlags
	var account, env, mode string
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&load.ConfigData, "config-data", "", "inline YAML config")
	cmd.Flags().StringVar(&account, "account", "", "account to switch (required)")
	cmd.Flags().StringVar(&mode, "set", "", "position mode to switch to: oneway or hedge (required)")
	cmd.Flags().StringVar(&env, "env", "", "environment whose credentials are used: prod or test; default follows the configuration env")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		load.DataDir, load.Configs, load.NoDefault = source.DataDir, config.ArrString(source.Configs), source.NoDefault
		load.Env = source.Env()
		if account == "" || mode == "" {
			return nil, cmdkit.Fail("invalid_arguments", "--account and --set are required.")
		}
		if env != "" && env != "prod" && env != "test" {
			return nil, cmdkit.Fail("invalid_arguments", "--env must be prod or test.")
		}
		load.TimeRangeOptional = true
		done, err := entry.SwitchPositionMode(cmd.Context(), &load, account, mode, preflight.AccountsOptions{Env: env})
		if err != nil {
			return nil, positionModeFailure(err)
		}
		data := positionModeData{SchemaVersion: PositionModeSchemaVersion, Switched: done}
		for _, item := range done {
			if item.Issue != nil {
				return data, cmdkit.QueryExit{Code: 2}
			}
		}
		return data, nil
	})
	return cmd
}

// positionModeFailure types a failed switch; venue texts can quote credentials, so only fixed texts and the
// typed refusals are shown.
func positionModeFailure(err error) error {
	var banErr *errs.Error
	switch {
	case errors.Is(err, preflight.ErrAccountBusy):
		return cmdkit.Fail("account_in_use", "A running bot holds this account (its order-sender lease); switch the position mode from that bot's Dashboard, or stop the bot first.")
	case errors.Is(err, preflight.ErrUnknownAccount):
		return cmdkit.Fail("invalid_arguments", "--account names no tradable account of the configuration.")
	case errors.Is(err, preflight.ErrPositionModeNoSession):
		return cmdkit.Fail("unsupported", "The account has no contract market whose venue can switch the position mode.")
	case errors.As(err, &banErr) && banErr.Code == errs.CodePositionModeConflict:
		return cmdkit.Fail("open_positions_or_orders", "The exchange refuses the switch while the account has open positions or open orders; close them first.")
	case errors.As(err, &banErr) && (banErr.Code == errs.CodeForbidden || banErr.Code == errs.CodeUnauthorized || banErr.Code == errs.CodeAccountRestricted):
		return cmdkit.Fail("no_permission", "The API key may not change the position mode.")
	case errors.As(err, &banErr) && banErr.Code == errs.CodeParamInvalid:
		return cmdkit.Fail("invalid_arguments", "--set takes oneway or hedge.")
	}
	if issues := config.IssuesOf(err); len(issues) > 0 {
		return cmdkit.Fail(issues[0].Code, issues[0].Message)
	}
	return cmdkit.Fail("switch_failed", "The position mode could not be switched: the configuration or the venue session failed.")
}
