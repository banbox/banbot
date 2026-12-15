package research

import (
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/entry"
	"github.com/spf13/cobra"
)

// sessionQuery is the shared shape of the read-only factor-session commands: the process-level flags, the
// policy selector and the typed run they describe.
type sessionQuery struct {
	cmdkit.Common
	Policy string
}

func (q *sessionQuery) bind(cmd *cobra.Command) {
	q.Common.Bind(cmd.Flags())
	cmd.Flags().StringVar(&q.Policy, "policy", "", "factor policy (strategy id); required when the configuration has several")
}

// run is the typed run of the command: flags captured, the root of the command context attached.
func (q *sessionQuery) run(cmd *cobra.Command) entry.RunOptions {
	q.Capture(cmd.Flags())
	process := q.Process()
	process.Root = entry.RootFrom(cmd.Context())
	return entry.RunOptions{Process: process}
}

// sessionFailure maps the typed failures of the factor-session queries to stable query codes; other errors keep
// their own classification.
func sessionFailure(err error) error {
	var bounds *entry.BoundsError
	var noDecision *entry.NoDecisionError
	var ambiguous *entry.AmbiguousPolicyError
	var unknown *entry.UnknownPolicyError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &bounds):
		return cmdkit.FailWith("bounds_exceeded", "The request exceeds a bound of this read-only query: "+bounds.Error()+".",
			map[string]any{"bound": bounds.Bound, "limit": bounds.Limit, "got": bounds.Got})
	case errors.As(err, &noDecision):
		return cmdkit.FailWith("no_decision", "No decision at or before the as-of time: the replay window holds none ("+noDecision.Reason+"); the earliest usable start is "+time.UnixMilli(noDecision.EarliestFromMS).UTC().Format(time.RFC3339)+".",
			map[string]any{"reason": noDecision.Reason, "from_ms": noDecision.FromMS, "earliest_from_ms": noDecision.EarliestFromMS, "earliest_from": time.UnixMilli(noDecision.EarliestFromMS).UTC().Format(time.RFC3339), "decision_interval_ms": noDecision.IntervalMS})
	case errors.Is(err, entry.ErrNoDecision):
		return cmdkit.Fail("no_decision", "No decision at or before the as-of time: the replay window holds none (before the first bar, or the warm-up is not complete).")
	case errors.Is(err, entry.ErrNoScreen):
		return cmdkit.Fail("no_screen", "The factor policy has no screen section.")
	case errors.Is(err, entry.ErrNoFactorPolicy):
		return cmdkit.Fail("no_factor_policy", "The configuration has no factor policy.")
	case errors.As(err, &ambiguous), errors.As(err, &unknown):
		return cmdkit.Fail("invalid_arguments", err.Error())
	}
	return err
}

// NewFactorValues is `factor-values`: the factor values of some instruments in a decision-time window, computed by
// the replay session a run uses, read-only and bounded.
func NewFactorValues() *cobra.Command {
	var q sessionQuery
	var sids []int32
	var spec, from, to string
	var maxRows, maxDays int
	cmd := &cobra.Command{Use: "factor-values", Short: "preview the factor values of instruments in a window (bounded, read-only)", Args: cobra.NoArgs}
	q.bind(cmd)
	cmd.Flags().StringVar(&spec, "spec", "", "standalone YAML expression spec that replaces the expressions of the policy (default: the configured ones)")
	cmd.Flags().Int32SliceVar(&sids, "sid", nil, "instrument id to report; repeat or comma-separate (1 to 100)")
	cmd.Flags().StringVar(&from, "from", "", "first decision time (inclusive), read like --timestart; required")
	cmd.Flags().StringVar(&to, "to", "", "last decision time (inclusive); required")
	cmd.Flags().IntVar(&maxRows, "max-rows", 0, fmt.Sprintf("row bound (default %d, hard limit %d)", entry.DefaultFactorValuesRows, entry.HardFactorValuesRows))
	cmd.Flags().IntVar(&maxDays, "max-days", 0, fmt.Sprintf("window bound in days (default %d, hard limit %d)", entry.DefaultFactorValuesSpanMS/86_400_000, entry.HardFactorValuesSpanMS/86_400_000))
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		if len(sids) == 0 || from == "" || to == "" {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --sid, --from and --to.")
		}
		req := entry.FactorValuesRequest{Policy: q.Policy, SIDs: sids, From: from, To: to, MaxRows: maxRows, MaxSpanMS: int64(maxDays) * 86_400_000}
		if spec != "" {
			parsed, err := readExpressionSpec(spec)
			if err != nil {
				return nil, cmdkit.Fail("invalid_expression", "Could not read the expression specification: "+err.Error())
			}
			req.Spec = &parsed
		}
		out, err := entry.QueryFactorValues(cmd.Context(), q.run(cmd), req)
		if err != nil {
			return nil, sessionFailure(err)
		}
		return out, nil
	})
	return cmd
}

// NewScreen is `screen`: the stock-selection funnel of a factor policy as of a time, with the remaining count and
// the names after every step, computed by the same session as a run.
func NewScreen() *cobra.Command {
	var q sessionQuery
	var asof, from string
	cmd := &cobra.Command{Use: "screen", Short: "preview the stock-selection funnel of a factor policy as of a time", Args: cobra.NoArgs}
	q.bind(cmd)
	cmd.Flags().StringVar(&asof, "asof", "", "as-of time, read like --timestart; the funnel of the last decision at or before it (required)")
	cmd.Flags().StringVar(&from, "from", "", fmt.Sprintf("start of the preview replay (default the warm-up of the plan plus %d days before --asof, aligned down to a decision period boundary of the policy); pass the start of the run to reproduce its selection exactly", entry.DefaultScreenLookbackDays))
	query := func(cmd *cobra.Command) (*entry.ScreenPreview, error) {
		if asof == "" {
			return nil, cmdkit.Fail("invalid_arguments", "Specify --asof.")
		}
		out, err := entry.QueryScreen(cmd.Context(), q.run(cmd), entry.ScreenRequest{Policy: q.Policy, AsOf: asof, From: from})
		return out, sessionFailure(err)
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error {
		out, err := query(cmd)
		if err != nil {
			return err
		}
		writeScreenText(cmd.OutOrStdout(), out)
		return nil
	}
	cmdkit.AddJSONQuery(cmd, func(cmd *cobra.Command, _ []string) (any, error) {
		out, err := query(cmd)
		if err != nil {
			return nil, err
		}
		return out, nil
	})
	return cmd
}

// writeScreenText prints the funnel: one line per step with the counts and the names left.
func writeScreenText(w io.Writer, p *entry.ScreenPreview) {
	fmt.Fprintf(w, "policy %s  as-of %d  decision %d\n", p.Policy, p.AsOfMS, p.DecisionTimeMS)
	for _, s := range p.Steps {
		names := make([]string, len(s.Names))
		for i, n := range s.Names {
			names[i] = n.Symbol
			if n.Symbol == "" {
				names[i] = fmt.Sprint(n.SID)
			}
		}
		fmt.Fprintf(w, "%-12s %-10s remaining %-5d dropped %-5d invalid %-5d %s\n", s.Name, s.Kind, s.Remaining, s.Dropped, s.Invalid, strings.Join(names, " "))
	}
}

// AddFactorSessionCommands registers `factor-values` and `screen` on the root command.
func AddFactorSessionCommands(root *cobra.Command) {
	root.AddCommand(NewFactorValues(), NewScreen())
}
