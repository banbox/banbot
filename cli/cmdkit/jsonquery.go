package cmdkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/banbox/banexg/log"
	"github.com/spf13/cobra"
	"go.uber.org/zap/zapcore"
)

// SchemaVersion is the version of the JSON envelope of the query commands.
const SchemaVersion = 1

// QueryError is a machine-readable query failure: Code is stable, Message is safe to show.
type QueryError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	// Details is optional structured context of the failure (for example located diagnostics); omitted when nil.
	Details any `json:"details,omitempty"`
}

func (e *QueryError) Error() string { return e.Message }

type queryEnvelope struct {
	Version int         `json:"version"`
	Data    any         `json:"data,omitempty"`
	Error   *QueryError `json:"error,omitempty"`
}

// QueryExit ends a JSON query command with a non-zero status after its envelope was written.
type QueryExit struct{ Code int }

func (e QueryExit) Error() string { return fmt.Sprintf("JSON command exited with status %d", e.Code) }

// Fail builds the error of a JSON query command.
func Fail(code, message string) error { return &QueryError{Code: code, Message: message} }

// FailWith is Fail with structured details; details must hold no secrets.
func FailWith(code, message string, details any) error {
	return &QueryError{Code: code, Message: message, Details: details}
}

// AddJSONQuery registers machine output on one command. The legacy handler retains
// its existing output and errors when --json is unset.
func AddJSONQuery(cmd *cobra.Command, run func(*cobra.Command, []string) (any, error)) {
	legacy := cmd.RunE
	cmd.Flags().Bool("json", false, "emit a versioned JSON result on stdout")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if !jsonQueryEnabled(cmd) && legacy != nil {
			return legacy(cmd, args)
		}
		data, err := run(cmd, args)
		if !jsonQueryEnabled(cmd) {
			var exit QueryExit
			if err != nil && !(errors.As(err, &exit) && data != nil) {
				return err
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			encoder.SetIndent("", "  ")
			if encodeErr := encoder.Encode(NormalizeEmptyCollections(data)); encodeErr != nil {
				return encodeErr
			}
			return err // a QueryExit after the result was written
		}
		return writeJSONQuery(cmd, data, err)
	}

	validate := cmd.Args
	cmd.Args = func(cmd *cobra.Command, args []string) error {
		if validate == nil {
			return nil
		}
		err := validate(cmd, args)
		if err != nil && jsonQueryEnabled(cmd) {
			return writeJSONQuery(cmd, nil, Fail("invalid_arguments", "Check positional arguments with --help."))
		}
		return err
	}
	cmd.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		if jsonQueryEnabled(cmd) {
			return writeJSONQuery(cmd, nil, Fail("invalid_arguments", "Check option names and values with --help."))
		}
		return err
	})
}

func jsonQueryEnabled(cmd *cobra.Command) bool {
	on, _ := cmd.Flags().GetBool("json")
	if on {
		return true
	}
	// Option parsing can stop before the machine-output flag is reached.
	// ExecuteContext records the explicit invocation on the selected command.
	return cmd.Annotations["banbot/json-query"] == "true"
}

// SetJSONQueryInvocation records on the selected command that machine output was requested and reports it.
func SetJSONQueryInvocation(root *cobra.Command, args []string) bool {
	cmd, rest, err := root.Find(args)
	if err != nil || cmd.Flags().Lookup("json") == nil {
		return false
	}
	// Skip known option values while looking for the machine-output flag.
	flags := cmd.Flags()
	requested := false
	for i := 0; i < len(rest); i++ {
		arg := rest[i]
		if arg == "--" {
			break
		}
		name, value, hasValue := strings.Cut(arg, "=")
		if name == "--json" {
			enabled, parseErr := strconv.ParseBool(value)
			requested = !hasValue || parseErr != nil || enabled
		}
		if !hasValue && strings.HasPrefix(name, "--") {
			if flag := flags.Lookup(name[2:]); flag != nil && flag.NoOptDefVal == "" {
				i++
			}
		}
	}
	if requested {
		if cmd.Annotations == nil {
			cmd.Annotations = make(map[string]string)
		}
		cmd.Annotations["banbot/json-query"] = "true"
	}
	return requested
}

func writeJSONQuery(cmd *cobra.Command, data any, err error) error {
	body := queryEnvelope{Version: SchemaVersion, Data: NormalizeEmptyCollections(data)}
	var exit QueryExit
	code := 0
	switch {
	case err == nil:
	case errors.As(err, &exit):
		code = exit.Code
	default:
		code = 2
		body.Data = nil
		if !errors.As(err, &body.Error) {
			body.Error = &QueryError{Code: "query_failed", Message: "The query could not be completed."}
		}
		_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "Error:", body.Error.Message)
	}
	raw, encodeErr := json.Marshal(body)
	if encodeErr != nil {
		return writeJSONQuery(cmd, nil, Fail("output_failed", "Could not encode the query result."))
	}
	if _, writeErr := cmd.OutOrStdout().Write(append(raw, '\n')); writeErr != nil {
		_, _ = io.WriteString(cmd.ErrOrStderr(), "Error: Could not write the query result.\n")
		return QueryExit{Code: 2}
	}
	if code != 0 {
		return QueryExit{Code: code}
	}
	return nil
}

// ExitError ends a command with a process exit code. Message, when set, is written to stderr by the root
// command; a command that already reported its result leaves it empty.
type ExitError struct {
	Code    int
	Message string
}

func (e ExitError) Error() string { return e.Message }

type processStreamsKey struct{}

// WithProcessStreams marks the context of a process entry point (RunCmd) that owns os.Stdout and the global
// logger. Embedded callers do not set it, so their streams are never swapped.
func WithProcessStreams(ctx context.Context) context.Context {
	return context.WithValue(ctx, processStreamsKey{}, true)
}

// ReserveJSONStdout keeps stdout for the JSON document of a `--json` command: when the process owns its streams,
// os.Stdout and the global logger move to stderr, and the command tree keeps writing its result to the original
// stdout. Every `--json` command goes through here, so no log line or stray print can corrupt the document.
func ReserveJSONStdout(ctx context.Context, root *cobra.Command) {
	if owned, _ := ctx.Value(processStreamsKey{}).(bool); !owned {
		return
	}
	root.SetOut(os.Stdout)
	os.Stdout = os.Stderr
	logger, props, err := log.InitLoggerWithWriteSyncer(&log.Config{Level: "debug", DisableErrorVerbose: true},
		zapcore.Lock(zapcore.AddSync(os.Stderr)), nil)
	if err == nil {
		log.ReplaceGlobals(logger, props)
	}
}
