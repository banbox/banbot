// Package series defines the `banbot series` command group: custom series download, listing, fundamentals and
// reference data sync.
package series

import (
	"context"
	"encoding/json"
	"io"
	"strings"

	"github.com/banbox/banbot/cli/cmdkit"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/entry"
	ormFin "github.com/banbox/banbot/orm/fin"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// DownOptions are the flags of `series down`.
type DownOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.TimeRangeFlags
	cmdkit.PairFlags
	cmdkit.TimeFrameFlags
	Tables string
}

func (o *DownOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.TimeRangeFlags.Bind(fs)
	o.PairFlags.Bind(fs)
	o.TimeFrameFlags.Bind(fs)
	fs.StringVar(&o.Tables, "tables", "", "comma-separated registered source names")
}

func (o *DownOptions) Validate() error { return nil }

func (o *DownOptions) Process() entry.Process {
	return cmdkit.Build(&o.Common, &o.TimeRangeFlags, &o.PairFlags)
}

// NewDown is `series down`.
func NewDown() *cobra.Command {
	return cmdkit.Command("down", "download registered custom series", &DownOptions{},
		func(_ context.Context, o *DownOptions) error {
			return cmdkit.Err(entry.RunSeriesDown(o.Process(), cmdkit.Split(o.Tables), o.TimeFrameFlags.List()))
		})
}

type seriesFieldDefinition struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Role string `json:"role,omitempty"`
}

type seriesDefinition struct {
	Name      string                  `json:"name"`
	TimeFrame string                  `json:"timeframe"`
	Table     string                  `json:"table"`
	Fields    []seriesFieldDefinition `json:"fields"`
}

// NewList is `series list`.
func NewList() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "list",
		Short: "list registered custom series as JSON",
		Args:  cobra.NoArgs,
		RunE: func(command *cobra.Command, _ []string) error {
			sources, err := entry.RegisteredSeriesSources()
			if err != nil {
				return err
			}
			return writeSeriesDefinitions(command.OutOrStdout(), sources)
		},
	}
	cmdkit.AddJSONQuery(cmd, func(*cobra.Command, []string) (any, error) {
		sources, err := entry.RegisteredSeriesSources()
		if err != nil {
			return nil, err
		}
		return seriesDefinitions(sources), nil
	})
	return cmd
}

func writeSeriesDefinitions(out io.Writer, sources []datasource.DataSource) error {
	return json.NewEncoder(out).Encode(seriesDefinitions(sources))
}

func seriesDefinitions(sources []datasource.DataSource) []seriesDefinition {
	items := make([]seriesDefinition, 0, len(sources))
	for _, source := range sources {
		info := source.Info()
		fields := make([]seriesFieldDefinition, 0, len(info.Binding.Fields))
		for _, field := range info.Binding.Fields {
			fields = append(fields, seriesFieldDefinition{Name: field.Name, Type: field.Type, Role: field.Role})
		}
		items = append(items, seriesDefinition{
			Name: info.Name, TimeFrame: info.TimeFrame, Table: info.Binding.Table, Fields: fields,
		})
	}
	return items
}

// FinDownOptions are the flags of `series fin-down`.
type FinDownOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.PairFlags
	Statements string
	Since      string
	Force      bool
}

func (o *FinDownOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.PairFlags.Bind(fs)
	fs.StringVar(&o.Statements, "statements", "", "comma-separated statements: "+strings.Join(ormFin.FinStatements(), ", ")+" (default all)")
	fs.StringVar(&o.Since, "since", "", "earliest fiscal period end to request for symbols never synced (default: all the source has)")
	fs.BoolVar(&o.Force, "force", false, "request again even when the last sync is recent")
}

func (o *FinDownOptions) Validate() error { return nil }

func (o *FinDownOptions) Process() entry.Process { return cmdkit.Build(&o.Common, &o.PairFlags) }

// NewFinDown is `series fin-down`: it downloads the fundamentals (financial statements and valuation
// snapshots) of the configured pair list, or of --pairs, each from the data venue of its market.
func NewFinDown() *cobra.Command {
	command := cmdkit.CommandOut("fin-down", "download fundamentals (financial statements, valuation) of the configured or given symbols", &FinDownOptions{},
		func(ctx context.Context, o *FinDownOptions, out io.Writer) error {
			return cmdkit.Err(entry.RunFinDown(ctx, o.Process(), entry.FinDownRequest{
				Statements: o.Statements, Since: o.Since, Force: o.Force,
			}, out))
		})
	command.Aliases = []string{"sync-fin", "fin_down"}
	return command
}

// RefSyncOptions are the flags of `series ref-sync`.
type RefSyncOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	Groups, GroupKinds, FX, Curves []string
	GroupParams                    map[string]string
	Swap, Bonds, Force             bool
}

func (o *RefSyncOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	fs.StringSliceVar(&o.Groups, "groups", nil, "membership groups, e.g. index:000300.SH,flag:risk_warning")
	fs.StringSliceVar(&o.GroupKinds, "group-kinds", nil, "sync every group of these kinds that a venue lists, e.g. sector")
	fs.StringToStringVar(&o.GroupParams, "group-param", nil, "key=value passed to the venue's group listing (e.g. the classification scheme)")
	fs.StringSliceVar(&o.FX, "fx", nil, "currency pairs BASE/QUOTE, optionally BASE/QUOTE@venue")
	fs.StringSliceVar(&o.Curves, "curves", nil, "yield curves as venue:curve:currency")
	fs.BoolVar(&o.Swap, "swap", false, "store today's overnight financing rates of the venues that publish them")
	fs.BoolVar(&o.Bonds, "bonds", false, "store the terms (bond_info) of every bond instrument of the markets whose venue publishes them")
	fs.BoolVar(&o.Force, "force", false, "request again even when the last sync is recent")
}

func (o *RefSyncOptions) Validate() error { return nil }

// NewRefSync is `series ref-sync`: it brings reference data up to date from the data venues of the configured
// markets: group memberships (index constituents, sectors, flags), FX rates, yield curves and overnight
// financing rates and bond terms.
func NewRefSync() *cobra.Command {
	command := cmdkit.CommandOut("ref-sync", "sync reference data: group memberships, FX rates, yield curves, swap rates, bond terms", &RefSyncOptions{},
		func(ctx context.Context, o *RefSyncOptions, out io.Writer) error {
			return cmdkit.Err(entry.RunRefSync(ctx, o.Process(), entry.RefSyncRequest{
				Groups: o.Groups, GroupKinds: o.GroupKinds, FX: o.FX, Curves: o.Curves, GroupParams: o.GroupParams,
				Swap: o.Swap, Bonds: o.Bonds, Force: o.Force,
			}, out))
		})
	command.Aliases = []string{"sync-ref", "ref_sync"}
	return command
}
