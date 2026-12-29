package research

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/kb"
	"github.com/banbox/banbot/pkg/sysx"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/dev"
	"github.com/spf13/cobra"
)

const skillLangUsage = "skill language: en or cn (default: cn on a Chinese system locale, else en)"

// skillLang resolves an empty --lang from the system locale.
func skillLang(flag string) string {
	if flag != "" {
		return flag
	}
	return kb.LangOf(sysx.GetSystemLanguage())
}

func addWorkflowCommands(parent *cobra.Command) {
	var installLang string
	install := &cobra.Command{
		Use: "install SKILLS_DIR", Short: "export the strategy-research skill, references and tools",
		Args: cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			return research.InstallIn(skillLang(installLang), args[0])
		},
	}
	install.Flags().StringVar(&installLang, "lang", "", skillLangUsage)
	var opts research.InitOptions
	var spec string
	initRun := &cobra.Command{
		Use: "init SOURCE RUN_DIR", Short: "freeze external strategy source and create a private research workspace",
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			opts.Source, opts.Dir = args[0], args[1]
			if spec != "" {
				p, err := research.LoadProtocol(spec)
				if err != nil {
					return err
				}
				opts.Protocol = &p
			}
			opts.Lang = skillLang(opts.Lang)
			if err := research.Init(opts); err != nil {
				return err
			}
			fmt.Fprintln(cmd.OutOrStdout(), opts.Dir)
			return nil
		},
	}
	flags := initRun.Flags()
	flags.StringVar(&opts.Config, "config", "", "self-contained YAML pointing to local research data")
	flags.StringVar(&opts.Markets, "markets", "", "Banbot JSON market snapshot")
	flags.StringVar(&opts.BanbotSource, "banbot-source", "", "optional local Banbot source checkout")
	flags.StringVar(&opts.Lang, "lang", "", skillLangUsage)
	flags.StringVar(&opts.ID, "id", "", "run ID (defaults to the run directory name)")
	flags.StringVar(&spec, "protocol", "", "preset (default, smoke, light) or complete protocol JSON file")
	_ = initRun.MarkFlagRequired("config")
	_ = initRun.MarkFlagRequired("markets")
	parent.AddCommand(install, initRun)
	addResearchRunCommands(parent)
}

type researchRunAction func(*cobra.Command, *research.Run, []string) (any, error)

func researchRunCommand(use, summary string, args cobra.PositionalArgs, action researchRunAction) *cobra.Command {
	return &cobra.Command{
		Use: use, Short: summary, Args: args,
		RunE: func(cmd *cobra.Command, args []string) error {
			run, err := research.OpenRun(args[0])
			if err != nil {
				return err
			}
			defer run.Close()
			result, err := action(cmd, run, args)
			if err != nil {
				return err
			}
			encoder := json.NewEncoder(cmd.OutOrStdout())
			encoder.SetIndent("", "  ")
			return encoder.Encode(result)
		},
	}
}

func addResearchRunCommands(parent *cobra.Command) {
	read := func(use, desc string, action func(context.Context, *research.Run) (any, error)) *cobra.Command {
		return researchRunCommand(use, desc, cobra.ExactArgs(1), func(cmd *cobra.Command, run *research.Run, _ []string) (any, error) {
			return action(cmd.Context(), run)
		})
	}
	parent.AddCommand(
		read("status RUN_DIR", "read stage state and history", func(_ context.Context, run *research.Run) (any, error) { return run.Stages() }),
		read("protocol RUN_DIR", "read protocol, deviations and revision history", func(_ context.Context, run *research.Run) (any, error) { return run.Protocol() }),
		read("check RUN_DIR", "independently verify run evidence offline", func(ctx context.Context, run *research.Run) (any, error) { return run.Check(ctx) }),
		read("register-metrics RUN_DIR", "verify and register trial metrics and rating", func(ctx context.Context, run *research.Run) (any, error) { return run.RegisterMetrics(ctx) }),
		researchRunCommand("plan RUN_DIR PLAN.json", "append matrix rows or withdraw an unsubmitted trial with a reason", cobra.ExactArgs(2),
			func(cmd *cobra.Command, run *research.Run, args []string) (any, error) {
				var plan research.MatrixPlan
				if err := readResearchArgs(args[1], &plan); err != nil {
					return nil, err
				}
				return run.Plan(cmd.Context(), plan)
			}),
	)
	var note, textFile string
	var registered bool
	summary := &cobra.Command{
		Use: "summary RUN_DIR [RUN_DIR...]", Short: "compare default-timeframe trials or aggregate registered runs",
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if !registered && len(args) != 1 {
				return fmt.Errorf("use --registered when summarizing multiple runs")
			}
			result := make(map[string]research.RegisteredMetrics)
			for _, dir := range args {
				run, err := research.OpenRun(dir)
				if err != nil {
					return err
				}
				if !registered {
					rows, err := run.ScreenSummary()
					run.Close()
					if err != nil {
						return err
					}
					return json.NewEncoder(cmd.OutOrStdout()).Encode(rows)
				}
				entry, err := run.RegisteredMetrics()
				run.Close()
				if err != nil {
					return err
				}
				result[entry.Metrics.RunID] = entry
			}
			rows := make([]research.RegisteredMetrics, 0, len(result))
			for _, id := range slices.Sorted(maps.Keys(result)) {
				rows = append(rows, result[id])
			}
			return json.NewEncoder(cmd.OutOrStdout()).Encode(rows)
		},
	}
	summary.Flags().BoolVar(&registered, "registered", false, "aggregate run registrations by run ID")
	stage := researchRunCommand("stage RUN_DIR STAGE ACTION", "record a stage transition or save its narrative", cobra.ExactArgs(3),
		func(cmd *cobra.Command, run *research.Run, args []string) (any, error) {
			if args[2] == "save_text" {
				raw, err := os.ReadFile(textFile)
				if err != nil {
					return nil, err
				}
				return map[string]string{"stage": args[1]}, run.SaveStageText(cmd.Context(), args[1], string(raw))
			}
			return run.Stage(cmd.Context(), args[1], args[2], note)
		})
	stage.Flags().StringVar(&note, "note", "", "reason for failed, blocked, or reopen")
	stage.Flags().StringVar(&textFile, "file", "", "narrative evidence to publish with save_text")
	var reason string
	change := researchRunCommand("set-protocol RUN_DIR PRESET_OR_FILE", "replace protocol and record the reason", cobra.ExactArgs(2),
		func(cmd *cobra.Command, run *research.Run, args []string) (any, error) {
			p, err := research.LoadProtocol(args[1])
			if err != nil {
				return nil, err
			}
			return run.SetProtocol(cmd.Context(), p, reason)
		})
	change.Flags().StringVar(&reason, "reason", "", "reason for the revision")
	var fidelity string
	var offline bool
	audit := researchRunCommand("audit RUN_DIR PRIMARY", "write audit, report evidence, rating and metrics", cobra.ExactArgs(2),
		func(cmd *cobra.Command, run *research.Run, args []string) (any, error) {
			if offline {
				return run.AuditRun(cmd.Context(), args[1], fidelity, nil)
			}
			server, close, err := openResearchServer(cmd.Context(), args[0])
			if err != nil {
				return nil, err
			}
			defer close()
			return run.AuditRun(cmd.Context(), args[1], fidelity, server.ResearchBarSource())
		})
	audit.Flags().StringVar(&fidelity, "fidelity", "faithful", "strategy fidelity: faithful or adapted")
	audit.Flags().BoolVar(&offline, "offline", false, "verify local evidence without querying K-lines")
	var apply bool
	prune := read("prune RUN_DIR", "preview or apply verified cleanup", func(ctx context.Context, run *research.Run) (any, error) { return run.Prune(ctx, apply) })
	prune.Flags().BoolVar(&apply, "apply", false, "apply or resume the saved cleanup plan")
	advance := researchRunCommand("advance RUN_DIR", "run one matrix trial to completion with the workspace binary", cobra.ExactArgs(1),
		func(cmd *cobra.Command, run *research.Run, args []string) (any, error) {
			return advanceResearchCLI(cmd, run, args[0], false)
		})
	revalidate := researchRunCommand("revalidate RUN_DIR [PLAN.json]", "save a frozen plan or run one frozen trial", cobra.RangeArgs(1, 2),
		func(cmd *cobra.Command, run *research.Run, args []string) (any, error) {
			if len(args) == 2 {
				var plan research.RevalidationPlan
				if err := readResearchArgs(args[1], &plan); err != nil {
					return nil, err
				}
				return plan, run.SetRevalidation(cmd.Context(), plan)
			}
			return advanceResearchCLI(cmd, run, args[0], true)
		})
	parent.AddCommand(stage, change, audit, prune, advance, revalidate, summary)
}

func readResearchArgs(path string, value any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, value)
}

func openResearchServer(ctx context.Context, dir string) (*dev.DevServer, func(), error) {
	workspace, err := filepath.Abs(filepath.Join(dir, "workspace"))
	if err != nil {
		return nil, nil, err
	}
	return entry.NewDevMCPServer(entry.RootFrom(ctx))(&dev.CmdArgs{StrategyDir: workspace, DataDir: filepath.Join(workspace, "data")})
}

func advanceResearchCLI(cmd *cobra.Command, run *research.Run, dir string, frozen bool) (research.Progress, error) {
	var progress research.Progress
	if err := run.WorkspaceBinaryMatches(); err != nil {
		return progress, err
	}
	server, close, err := openResearchServer(cmd.Context(), dir)
	if err != nil {
		return progress, err
	}
	defer close()
	if err := server.StartResearchBacktests(); err != nil {
		return progress, err
	}
	ctx := cmd.Context()
	for {
		progress, err = run.Advance(ctx, server.ResearchBackend(), frozen)
		if err != nil || (progress.Status != "submitted" && progress.Status != "running" && progress.Status != "timeout") {
			return progress, err
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return progress, ctx.Err()
		case <-timer.C:
		}
	}
}
