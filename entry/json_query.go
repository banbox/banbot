package entry

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
)

const cliSchemaVersion = 1

type queryError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *queryError) Error() string { return e.Message }

type queryEnvelope struct {
	Version int         `json:"version"`
	Data    any         `json:"data,omitempty"`
	Error   *queryError `json:"error,omitempty"`
}

type queryExit struct{ code int }

func (e queryExit) Error() string { return fmt.Sprintf("JSON command exited with status %d", e.code) }

// Register machine output on individual commands. The legacy handler retains
// its existing output and errors when --json is unset.
func addJSONQuery(cmd *cobra.Command, run func(*cobra.Command, []string) (any, error)) {
	legacy := cmd.RunE
	cmd.Flags().Bool("json", false, "emit a versioned JSON result on stdout")
	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		if !jsonQueryEnabled(cmd) && legacy != nil {
			return legacy(cmd, args)
		}
		data, err := run(cmd, args)
		if !jsonQueryEnabled(cmd) {
			if err != nil {
				return err
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			encoder.SetIndent("", "  ")
			return encoder.Encode(data)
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
			return writeJSONQuery(cmd, nil, &queryError{"invalid_arguments", "Check positional arguments with --help."})
		}
		return err
	}
	cmd.SetFlagErrorFunc(func(cmd *cobra.Command, err error) error {
		if jsonQueryEnabled(cmd) {
			return writeJSONQuery(cmd, nil, &queryError{"invalid_arguments", "Check option names and values with --help."})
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

func setJSONQueryInvocation(root *cobra.Command, args []string) {
	cmd, rest, err := root.Find(args)
	if err != nil || cmd.Flags().Lookup("json") == nil {
		return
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
}

func writeJSONQuery(cmd *cobra.Command, data any, err error) error {
	body := queryEnvelope{Version: cliSchemaVersion, Data: data}
	var exit queryExit
	code := 0
	switch {
	case err == nil:
	case errors.As(err, &exit):
		code = exit.code
	default:
		code = 2
		body.Data = nil
		if !errors.As(err, &body.Error) {
			body.Error = &queryError{"query_failed", "The query could not be completed."}
		}
		_, _ = fmt.Fprintln(cmd.ErrOrStderr(), "Error:", body.Error.Message)
	}
	raw, encodeErr := json.Marshal(body)
	if encodeErr != nil {
		return writeJSONQuery(cmd, nil, &queryError{"output_failed", "Could not encode the query result."})
	}
	if _, writeErr := cmd.OutOrStdout().Write(append(raw, '\n')); writeErr != nil {
		_, _ = io.WriteString(cmd.ErrOrStderr(), "Error: Could not write the query result.\n")
		return queryExit{2}
	}
	if code != 0 {
		return queryExit{code}
	}
	return nil
}
