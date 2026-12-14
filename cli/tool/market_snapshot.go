package tool

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/readmodel"
	"github.com/spf13/cobra"
)

// MarketSnapshotPayload is the payload of `tool market-snapshot`.
type MarketSnapshotPayload struct {
	SchemaVersion int    `json:"schema_version"`
	Backend       string `json:"backend"`
	Venue         string `json:"venue"`
	MarketType    string `json:"market_type"`
	// Path is the BanDataDir-relative `@` path of the written file; SHA256 its digest. Both go into the config
	// as `venues.<venue>.market_snapshot` and `market_snapshot_sha256`.
	Path    string `json:"path"`
	SHA256  string `json:"sha256"`
	Markets int    `json:"markets"`
	// Pending are the instruments left out because the master holds no facts for them (facts_pending).
	Pending []catalog.MasterFactGap `json:"pending"`
}

// NewMarketSnapshot is `tool market-snapshot`: it writes the market snapshot file of one venue and market type
// from the stored instrument master (the format `venues.<venue>.market_snapshot` loads) and prints its sha256.
func NewMarketSnapshot() *cobra.Command {
	var source cmdkit.ConfigSourceFlags
	var venue, marketType, out string
	cmd := &cobra.Command{Use: "market-snapshot", Short: "export a market_snapshot file and its sha256 from the stored instrument master", Args: cobra.NoArgs}
	source.Bind(cmd.Flags())
	cmd.Flags().StringVar(&venue, "venue", "", "venue id whose instruments are exported (scope or alias source)")
	cmd.Flags().StringVar(&marketType, "type", "", "market type of the venue session: spot, linear, inverse or option")
	cmd.Flags().StringVar(&out, "out", "", "BanDataDir-relative output path (default @market_snapshot/<venue>_<type>.json)")
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if venue == "" || !slices.Contains([]string{"spot", "linear", "inverse", "option"}, marketType) {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --venue and --type (spot, linear, inverse or option).")
		}
		rel := strings.TrimLeft(out, "$@\\/")
		if out == "" {
			rel = filepath.Join("market_snapshot", venue+"_"+marketType+".json")
		}
		dataDir := config.ResolveDataDir(source.DataDir)
		if dataDir == "" || rel == "" || strings.Contains(filepath.ToSlash(filepath.Clean(rel)), "..") {
			return nil, cmdkit.Fail("invalid_arguments", "--out must stay inside BanDataDir; set --datadir or BanDataDir.")
		}
		return cmdkit.QueryCatalog(cmd.Context(), &source, func(ctx context.Context, r *readmodel.Reader, _ *config.Config) (any, error) {
			snap, err := r.MarketSnapshot(ctx, venue, marketType)
			if err != nil {
				return nil, readError(err)
			}
			path := filepath.Join(dataDir, rel)
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				return nil, cmdkit.Fail("io_failed", "Could not create the output directory.")
			}
			if err := os.WriteFile(path, snap.Data, 0o644); err != nil {
				return nil, cmdkit.Fail("io_failed", "Could not write the snapshot file.")
			}
			return MarketSnapshotPayload{SchemaVersion: readmodel.SchemaVersion, Backend: r.Backend(), Venue: venue, MarketType: marketType,
				Path: "@" + filepath.ToSlash(rel), SHA256: snap.SHA256, Markets: snap.Markets, Pending: snap.Pending}, nil
		})
	})
	return cmd
}
