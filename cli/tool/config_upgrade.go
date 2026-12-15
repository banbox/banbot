package tool

import (
	"fmt"
	"io"
	"os"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/spf13/cobra"
)

// ConfigUpgradeResult is the `data` of `tool config-upgrade --json`: the upgraded YAML and the report of
// config.UpgradeReport. The YAML carries the values of the input (credentials included) exactly as the input did;
// the report itself carries only key paths and reasons.
type ConfigUpgradeResult struct {
	config.UpgradeReport
	YAML string `json:"yaml"`
}

// UpgradeConfigFile reads an old configuration ("-" is stdin) and upgrades it.
func UpgradeConfigFile(path string, stdin io.Reader, env config.EnvPolicy, opts config.UpgradeOptions) (*ConfigUpgradeResult, error) {
	var raw []byte
	var err error
	if path == "-" {
		raw, err = io.ReadAll(stdin)
	} else {
		raw, err = os.ReadFile(path)
	}
	if err != nil {
		return nil, cmdkit.Fail("config_unreadable", "Could not read the configuration file.")
	}
	out, report, err := config.UpgradeConfigWith(raw, env, opts)
	if err != nil {
		return nil, cmdkit.Fail("config_not_yaml", "The input is not a YAML mapping.")
	}
	return &ConfigUpgradeResult{UpgradeReport: *report, YAML: string(out)}, nil
}

// NewConfigUpgrade is `tool config-upgrade`: it rewrites an old configuration YAML (v0.9.x and earlier shapes)
// to the current shape and reports every applied, removed and review-needed key.
func NewConfigUpgrade() *cobra.Command {
	cmd := &cobra.Command{Use: "config-upgrade FILE|-", Short: "upgrade an old configuration YAML to the current shape", Args: cobra.ExactArgs(1)}
	var out, btCompat string
	var envFlag cmdkit.EnvFlag
	envFlag.Bind(cmd.Flags())
	cmd.Flags().StringVarP(&out, "out", "o", "", "write the upgraded YAML to this file instead of stdout (never the input file)")
	cmd.Flags().StringVar(&btCompat, "bt-compat", config.UpgradeCompatAuto, "bt_compat: v0.9 on an old backtest configuration: auto, never or always (never = the current backtest defaults)")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		res, err := UpgradeConfigFile(args[0], cmd.InOrStdin(), envFlag.Env(), config.UpgradeOptions{BtCompat: btCompat})
		if err != nil {
			return err
		}
		if out != "" {
			if out == args[0] {
				return fmt.Errorf("--out must differ from the input file")
			}
			if err := os.WriteFile(out, []byte(res.YAML), 0o600); err != nil {
				return fmt.Errorf("write %s: %w", out, err)
			}
		} else if _, err := io.WriteString(cmd.OutOrStdout(), res.YAML); err != nil {
			return err
		}
		stderr := cmd.ErrOrStderr()
		for _, item := range res.Applied {
			fmt.Fprintf(stderr, "applied  %s: %s -> %s\n", item.Rule, item.From, item.To)
		}
		for _, item := range res.Removed {
			fmt.Fprintf(stderr, "removed  %s: %s\n", item.Key, item.Reason)
		}
		for _, item := range res.Review {
			fmt.Fprintf(stderr, "review   %s: %s\n", item.Key, item.Reason)
		}
		for _, item := range res.Notes {
			fmt.Fprintf(stderr, "note     %s: %s\n", item.Key, item.Message)
		}
		return nil
	}
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, args []string) (any, error) {
		res, err := UpgradeConfigFile(args[0], cmd.InOrStdin(), envFlag.Env(), config.UpgradeOptions{BtCompat: btCompat})
		if err != nil {
			return nil, err
		}
		if out != "" {
			if out == args[0] {
				return nil, cmdkit.Fail("invalid_arguments", "--out must differ from the input file.")
			}
			if werr := os.WriteFile(out, []byte(res.YAML), 0o600); werr != nil {
				return nil, cmdkit.Fail("output_failed", "Could not write the --out file.")
			}
		}
		if !res.Valid {
			return res, cmdkit.QueryExit{Code: 2}
		}
		return res, nil
	})
	return cmd
}
