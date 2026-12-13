package kline

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banbot/orm/storage"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// RangesOptions are the flags of `kline ranges`.
type RangesOptions struct {
	cmdkit.ConfigSourceFlags
	SID    int32
	Offset int
	Limit  int
}

func (o *RangesOptions) Bind(fs *pflag.FlagSet) {
	o.ConfigSourceFlags.Bind(fs)
	fs.Int32Var(&o.SID, "sid", 0, "instrument ID from tool symbols")
	fs.IntVar(&o.Offset, "offset", 0, "number of segments to skip")
	fs.IntVar(&o.Limit, "limit", 100, "maximum segments (1 to 500)")
}

func (o *RangesOptions) Validate() error {
	if o.SID <= 0 || o.Offset < 0 || o.Limit < 1 || o.Limit > 500 {
		return cmdkit.Fail("invalid_arguments", "Specify a positive --sid, a non-negative offset and a limit from 1 to 500.")
	}
	return nil
}

// NewRanges is `kline ranges`: it reads the persisted coverage metadata of a SID.
func NewRanges() *cobra.Command {
	options := &RangesOptions{}
	cmd := &cobra.Command{Use: "ranges", Short: "read persisted coverage metadata for a SID", Args: cobra.NoArgs}
	options.Bind(cmd.Flags())
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if err := options.Validate(); err != nil {
			return nil, err
		}
		return cmdkit.QueryMarket(cmd.Context(), &options.ConfigSourceFlags, func(ctx context.Context, q *storage.Queries) (any, error) {
			rows, err := series.On(q).ListSRangesBySid(ctx, options.SID)
			if err != nil {
				return nil, err
			}
			start := min(options.Offset, len(rows))
			end := start + min(options.Limit, len(rows)-start)
			items := append([]*orm.SRange{}, rows[start:end]...)
			return map[string]any{"items": items, "total": len(rows)}, nil
		})
	})
	return cmd
}
