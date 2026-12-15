package tool

import (
	"fmt"

	"github.com/banbox/banbot/orm/storage"
	"github.com/spf13/cobra"
)

// NewInstallQuestDB is `tool install-questdb`: the one place where banbot installs QuestDB. It never runs on its
// own: opening a storage, `trade`, `hub`, `backtest`, `spider` and the servers only start a QuestDB that is already
// installed and otherwise fail with storage_backend_missing. `--net-off` refuses the installation without a request.
func NewInstallQuestDB() *cobra.Command {
	return newInstallQuestDB(storage.InstallOptions{})
}

func newInstallQuestDB(base storage.InstallOptions) *cobra.Command {
	var netOff bool
	cmd := &cobra.Command{
		Use:   "install-questdb",
		Short: "download and install QuestDB on this machine (explicit; never done implicitly)",
		Long: "Installs the pinned QuestDB release (Homebrew on macOS when available, otherwise the release tarball under " +
			"/opt/questdb or ~/.local/share/questdb). Nothing else in banbot installs software. With --net-off it fails " +
			"before any network request. An existing installation is left untouched.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			opts := base
			opts.NetOff = opts.NetOff || netOff
			res, err := storage.InstallQuestDB(cmd.Context(), opts)
			if err != nil {
				return err
			}
			if res.AlreadyInstalled {
				_, werr := fmt.Fprintf(cmd.OutOrStdout(), "QuestDB is already installed in %s\n", res.Dir)
				return werr
			}
			_, werr := fmt.Fprintf(cmd.OutOrStdout(), "QuestDB %s installed (%s) in %s\n", res.Version, res.Method, res.Dir)
			return werr
		},
	}
	cmd.Flags().BoolVar(&netOff, "net-off", false, "refuse to install: nothing is downloaded")
	return cmd
}
