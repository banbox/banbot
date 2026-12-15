package research

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/cli/cmdkit"
	"io"
	"os"

	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/runner"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// ExpressionSchemaVersion is the schema_version of the validate/explain --json payload and of the failure details.
// Adding a field does not bump it.
const ExpressionSchemaVersion = 1

// failureDiagnostics is the located explanation of a compile failure: the diagnostics of the specification, or none
// when the failure is not about the expressions (a bad combination, for instance).
func failureDiagnostics(spec expr.Spec, err error) []expr.Diagnostic {
	var out []expr.Diagnostic
	for _, d := range expr.Diagnose(spec) {
		if d.Severity == expr.SeverityError {
			out = append(out, d)
		}
	}
	return out
}

// warningsOf keeps the non-error diagnostics; the slice is never nil so the JSON is an array.
func warningsOf(all []expr.Diagnostic) []expr.Diagnostic {
	out := []expr.Diagnostic{}
	for _, d := range all {
		if d.Severity != expr.SeverityError {
			out = append(out, d)
		}
	}
	return out
}

// readExpressionSpec reads one standalone YAML expression spec (at most 1 MiB, one document, no unknown keys).
func readExpressionSpec(path string) (expr.Spec, error) {
	var spec expr.Spec
	file, err := os.Open(path)
	if err != nil {
		return spec, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil {
		return spec, err
	}
	if len(raw) > 1<<20 {
		return spec, fmt.Errorf("expression spec exceeds 1 MiB")
	}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	if err := decoder.Decode(&spec); err != nil {
		return spec, err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		return spec, fmt.Errorf("expression spec must contain one YAML document")
	}
	return spec, nil
}

// These commands compile a standalone expression spec without opening market
// data, execution accounts or a database. Research uses the normal factor command.
func AddExpressionCommands(root *cobra.Command) {
	for _, name := range []string{"validate", "explain"} {
		var path string
		command := &cobra.Command{Use: name, Short: "compile a standalone YAML expression spec", Args: cobra.NoArgs}
		var diagnostics []expr.Diagnostic // located problems of the last compile failure
		// failure is the one error both output modes report, so a failure has the same code under `--json` and
		// under `--error-format json`: invalid_arguments without --spec, otherwise invalid_expression. The text
		// mode names the cause; the JSON envelope keeps to fixed text (a YAML error can quote the input).
		failure := func(err error, text bool) error {
			if len(diagnostics) > 0 {
				msg := "The expression specification does not compile; see error.details.diagnostics."
				if text {
					msg = err.Error()
				}
				return cmdkit.FailWith("invalid_expression", msg,
					map[string]any{"schema_version": ExpressionSchemaVersion, "diagnostics": diagnostics})
			}
			if text {
				return cmdkit.Fail("invalid_expression", err.Error())
			}
			return cmdkit.Fail("invalid_expression", "Could not read or compile the standalone expression specification.")
		}
		compile := func() (any, error) {
			diagnostics = nil
			if path == "" {
				return nil, cmdkit.Fail("invalid_arguments", "--spec is required.")
			}
			spec, err := readExpressionSpec(path)
			if err != nil {
				return nil, err
			}
			plan, combo, err := runner.CompileDefinition(runner.Config{
				DecisionConfig: runner.DecisionConfig{
					Expressions: &spec,
				},
			})
			if err != nil {
				diagnostics = failureDiagnostics(spec, err)
				return nil, err
			}
			return map[string]any{
				"schema_version": ExpressionSchemaVersion, "diagnostics": warningsOf(expr.Diagnose(spec)),
				"hash": plan.Hash(), "timeframe": plan.TimeFrame(), "outputs": plan.Outputs(),
				"nodes": plan.NodeCount(), "warmup": plan.WarmupLength(), "retention": plan.StateRetention(),
				"inputs": plan.Inputs(), "combine": combo,
			}, nil
		}
		command.Flags().StringVar(&path, "spec", "", "standalone YAML expressions mapping")
		command.RunE = func(cmd *cobra.Command, _ []string) error {
			data, err := compile()
			if err != nil {
				var query *cmdkit.QueryError
				if errors.As(err, &query) {
					return err
				}
				return failure(err, true)
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(data)
		}
		cmdkit.AddJSONQuery(command, func(*cobra.Command, []string) (any, error) {
			data, err := compile()
			if err != nil {
				var query *cmdkit.QueryError
				if errors.As(err, &query) {
					return nil, err
				}
				return nil, failure(err, false)
			}
			return data, nil
		})
		root.AddCommand(command)
	}
}
