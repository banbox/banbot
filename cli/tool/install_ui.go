package tool

import (
	"fmt"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/pkg/sysx"
	"github.com/banbox/banbot/web/ui"
	"github.com/spf13/cobra"
)

// NewInstallUI is `tool install-ui`: it downloads the Web UI assets into <datadir>/uidist when they are missing or
// of another version. `trade` and the other unattended commands never fetch them (they serve the API without the
// UI); `bot web` fetches them itself when the network is on. `--net-off` refuses before any request.
func NewInstallUI() *cobra.Command {
	return newInstallUI(ui.Options{})
}

func newInstallUI(opts ui.Options) *cobra.Command {
	var dataDir string
	var netOff bool
	cmd := &cobra.Command{
		Use:   "install-ui",
		Short: "download the Web UI assets into the data directory (explicit; trade never does it)",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			dir := config.ResolveDataDir(dataDir)
			if dir == "" {
				return fmt.Errorf("specify --datadir or BanDataDir")
			}
			installed, err := ui.InstallAt(dir, sysx.GetSystemLanguage(), netOff, opts)
			if err != nil {
				return err
			}
			if !installed {
				_, werr := fmt.Fprintf(cmd.OutOrStdout(), "Web UI assets are current in %s/uidist\n", dir)
				return werr
			}
			_, werr := fmt.Fprintf(cmd.OutOrStdout(), "Web UI assets installed in %s/uidist\n", dir)
			return werr
		},
	}
	cmd.Flags().StringVar(&dataDir, "datadir", "", "path to the data directory")
	cmd.Flags().BoolVar(&netOff, "net-off", false, "refuse to install: nothing is downloaded")
	return cmd
}
