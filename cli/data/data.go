// Package data defines the `banbot data` command group: export, import and archive of market data.
package data

import (
	"context"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// ExportOptions are the flags of `data export`.
type ExportOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.OutputFlag
	cmdkit.ConcurFlag
}

func (o *ExportOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.OutputFlag.Bind(fs)
	o.ConcurFlag.Bind(fs)
}

func (o *ExportOptions) Validate() error { return nil }

// NewExport is `data export`.
func NewExport() *cobra.Command {
	return cmdkit.Command("export", "export data from the database to protobuf files", &ExportOptions{},
		func(_ context.Context, o *ExportOptions) error {
			return cmdkit.Err(entry.RunDataExport(o.Process(), o.Out, o.Concur))
		})
}

// ImportOptions are the flags of `data import`.
type ImportOptions struct {
	cmdkit.Common
	cmdkit.Deadlock
	cmdkit.InputFlag
	cmdkit.ConcurFlag
}

func (o *ImportOptions) Bind(fs *pflag.FlagSet) {
	o.Common.Bind(fs)
	o.Deadlock.Bind(fs)
	o.InputFlag.Bind(fs)
	o.ConcurFlag.Bind(fs)
}

func (o *ImportOptions) Validate() error { return nil }

// NewImport is `data import`.
func NewImport() *cobra.Command {
	return cmdkit.Command("import", "import protobuf files into the database", &ImportOptions{},
		func(_ context.Context, o *ImportOptions) error {
			return cmdkit.Err(entry.RunDataImport(o.Process(), o.In, o.Concur))
		})
}
