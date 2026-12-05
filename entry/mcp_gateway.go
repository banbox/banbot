package entry

import (
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/spf13/cobra"
)

func newMCPGatewayCommand() *cobra.Command {
	var configFile string
	command := &cobra.Command{
		Use: "gateway", Short: "serve read-only MCP tools for authorized robot nodes", Args: cobra.NoArgs,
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
	return command
}
