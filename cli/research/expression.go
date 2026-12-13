package research

import (
	"bytes"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/cli/cmdkit"
	"io"
	"os"

	"github.com/banbox/banbot/factor/expr"
	"github.com/banbox/banbot/factor/runner"
	"github.com/spf13/cobra"
	"gopkg.in/yaml.v3"
)

// These commands compile a standalone expression spec without opening market
// data, execution accounts or a database. Research uses the normal factor command.
func AddExpressionCommands(root *cobra.Command) {
	for _, name := range []string{"validate", "explain"} {
		var path string
		command := &cobra.Command{Use: name, Short: "compile a standalone YAML expression spec", Args: cobra.NoArgs}
		compile := func() (any, error) {
			if path == "" {
				return nil, fmt.Errorf("required flag(s) %q not set", "spec")
			}
			file, err := os.Open(path)
			if err != nil {
				return nil, err
			}
			defer file.Close()
			raw, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
			if err != nil {
				return nil, err
			}
			if len(raw) > 1<<20 {
				return nil, fmt.Errorf("expression spec exceeds 1 MiB")
			}
			decoder := yaml.NewDecoder(bytes.NewReader(raw))
			decoder.KnownFields(true)
			var spec expr.Spec
			if err := decoder.Decode(&spec); err != nil {
				return nil, err
			}
			var trailing any
			if err := decoder.Decode(&trailing); err != io.EOF {
				return nil, fmt.Errorf("expression spec must contain one YAML document")
			}
			plan, combo, err := runner.CompileDefinition(runner.Config{
				DecisionConfig: runner.DecisionConfig{
					Expressions: &spec,
				},
			})
			if err != nil {
				return nil, err
			}
			return map[string]any{
				"hash": plan.Hash(), "timeframe": plan.TimeFrame(), "outputs": plan.Outputs(),
				"nodes": plan.NodeCount(), "warmup": plan.WarmupLength(), "retention": plan.StateRetention(),
				"inputs": plan.Inputs(), "combine": combo,
			}, nil
		}
		command.Flags().StringVar(&path, "spec", "", "standalone YAML expressions mapping")
		command.RunE = func(cmd *cobra.Command, _ []string) error {
			data, err := compile()
			if err != nil {
				return err
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(data)
		}
		cmdkit.AddJSONQuery(command, func(*cobra.Command, []string) (any, error) {
			if path == "" {
				return nil, cmdkit.Fail("invalid_arguments", "--spec is required.")
			}
			data, err := compile()
			if err != nil {
				return nil, cmdkit.Fail("invalid_expression", "Could not read or compile the standalone expression specification.")
			}
			return data, nil
		})
		root.AddCommand(command)
	}
}
