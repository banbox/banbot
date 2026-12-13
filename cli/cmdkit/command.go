package cmdkit

import (
	"context"
	"github.com/banbox/banexg/errs"
	"io"

	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
)

// Command builds a command whose flags are the options' Bind. RunE captures the explicitly supplied flags,
// validates the options and runs the command with them. NoArgs applies unless the command is changed after.
func Command[O Options](use, short string, opts O, run func(ctx context.Context, opts O) error) *cobra.Command {
	command := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.NoArgs,
	}
	command.RunE = func(cmd *cobra.Command, _ []string) error {
		if err := cmd.Context().Err(); err != nil {
			return err
		}
		return runWith(cmd, opts, run)
	}
	opts.Bind(command.Flags())
	return command
}

// CommandOut is Command for a command that writes results to the command's output stream.
func CommandOut[O Options](use, short string, opts O, run func(ctx context.Context, opts O, out io.Writer) error) *cobra.Command {
	command := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  cobra.NoArgs,
	}
	command.RunE = func(cmd *cobra.Command, _ []string) error {
		if err := cmd.Context().Err(); err != nil {
			return err
		}
		return runWith(cmd, opts, func(ctx context.Context, opts O) error { return run(ctx, opts, cmd.OutOrStdout()) })
	}
	opts.Bind(command.Flags())
	return command
}

// CommandArgs is Command for a command that takes positional arguments (validated by args).
func CommandArgs[O Options](use, short string, args cobra.PositionalArgs, opts O, run func(ctx context.Context, opts O, args []string) error) *cobra.Command {
	command := &cobra.Command{
		Use:   use,
		Short: short,
		Args:  args,
	}
	command.RunE = func(cmd *cobra.Command, values []string) error {
		if err := cmd.Context().Err(); err != nil {
			return err
		}
		return runWith(cmd, opts, func(ctx context.Context, opts O) error { return run(ctx, opts, values) })
	}
	opts.Bind(command.Flags())
	return command
}

func runWith[O Options](cmd *cobra.Command, opts O, run func(ctx context.Context, opts O) error) error {
	if rt, ok := any(opts).(Runtime); ok {
		rt.Base().Capture(cmd.Flags())
		rt.Base().root = entry.RootFrom(cmd.Context())
	}
	if err := opts.Validate(); err != nil {
		return &UsageError{Err: err}
	}
	return run(cmd.Context(), opts)
}

// Err converts a *errs.Error result into an error without turning a nil pointer into a non-nil interface.
func Err(err *errs.Error) error {
	if err == nil {
		return nil
	}
	return err
}
