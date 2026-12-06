package entry

import (
	"fmt"
	"time"

	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/banbox/banbot/web/mcp/pairing"
	"github.com/spf13/cobra"
)

func newMCPGatewayCommand() *cobra.Command {
	var configFile string
	command := &cobra.Command{
		Use: "gateway", Short: "serve MCP tools for authorized robot nodes (pull and reverse-registered)", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			g, err := gateway.Load(configFile)
			if err != nil {
				return err
			}
			return g.Serve(cmd.Context())
		},
	}
	command.Flags().StringVar(&configFile, "config", "", "path to the gateway JSON configuration")
	_ = command.MarkFlagRequired("config")
	command.AddCommand(newMCPNodeTokenCommand(), newMCPGatewayPairCommand())
	return command
}

// newMCPNodeTokenCommand manages node registration tokens in the gateway's node token file.
func newMCPNodeTokenCommand() *cobra.Command {
	command := &cobra.Command{Use: "node-token", Short: "issue or revoke robot registration tokens"}
	var file, nodeID, label, dashboard string
	var accounts []string
	var days int
	issue := &cobra.Command{
		Use: "issue", Short: "create a node token bound to a node ID and accounts; the secret is printed once", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			token, err := gateway.IssueNodeToken(file, nodeID, label, dashboard, accounts, time.Duration(days)*24*time.Hour)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), token)
			return err
		},
	}
	issue.Flags().StringVar(&file, "file", "", "node token registry file")
	issue.Flags().StringVar(&nodeID, "node-id", "", "node ID the token is bound to")
	issue.Flags().StringSliceVar(&accounts, "account", nil, "account the node may serve (repeatable)")
	issue.Flags().StringVar(&label, "label", "", "display name shown by list_nodes")
	issue.Flags().StringVar(&dashboard, "dashboard-url", "", "robot dashboard origin used in approval links")
	issue.Flags().IntVar(&days, "days", 90, "token lifetime in days (1 to 366)")
	_ = issue.MarkFlagRequired("file")
	_ = issue.MarkFlagRequired("node-id")
	_ = issue.MarkFlagRequired("account")
	var revokeFile, revokeNode string
	revoke := &cobra.Command{
		Use: "revoke", Short: "revoke every token of a node; a connected node is disconnected within seconds", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			count, err := gateway.RevokeNodeTokens(revokeFile, revokeNode)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "revoked %d token(s)\n", count)
			return err
		},
	}
	revoke.Flags().StringVar(&revokeFile, "file", "", "node token registry file")
	revoke.Flags().StringVar(&revokeNode, "node-id", "", "node ID to revoke")
	_ = revoke.MarkFlagRequired("file")
	_ = revoke.MarkFlagRequired("node-id")
	command.AddCommand(issue, revoke)
	return command
}

// newMCPGatewayPairCommand asks the running gateway for a one-time pairing code and prints the paste-ready prompt.
func newMCPGatewayPairCommand() *cobra.Command {
	var configFile string
	var req pairing.CodeRequest
	command := &cobra.Command{
		Use: "pair", Short: "create a one-time pairing code for a fleet MCP client", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			res, err := gateway.RequestPairingCode(configFile, req)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s\n\npairing code %s, valid until %s UTC; the token lives %s\n", res.Prompt, res.Code,
				res.ExpiresAt.UTC().Format("15:04:05"), time.Duration(res.TokenTTLSeconds)*time.Second)
			return err
		},
	}
	command.Flags().StringVar(&configFile, "config", "", "path to the gateway JSON configuration")
	command.Flags().StringVar(&req.Level, "level", "read", "read, operate or trade (operate and trade allow forwarding approval requests)")
	command.Flags().StringVar(&req.Client, "client", "generic", "claude-code, codex, cursor, claude-desktop, vscode, gemini or generic")
	command.Flags().Float64Var(&req.TTLHours, "ttl-hours", 0, "token lifetime in hours; 0 selects the default")
	command.Flags().StringVar(&req.Lang, "lang", "en", "prompt language, zh or en")
	command.Flags().StringVar(&req.Label, "label", "", "label of the issued token")
	command.Flags().StringSliceVar(&req.Scope, "node", nil, "restrict the token to these node IDs (repeatable)")
	_ = command.MarkFlagRequired("config")
	return command
}
