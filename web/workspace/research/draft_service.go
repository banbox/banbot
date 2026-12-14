package research

import (
	"maps"
	"os"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/runcfg"
	exgutils "github.com/banbox/banexg/utils"
)

// DraftOut is a redacted draft configuration with the stored run it came from.
type DraftOut struct {
	Config string      `json:"config"`
	Source DraftSource `json:"source"`
}

// TrialDraftOut is the draft of one optimization trial; Legacy marks a trial stored without a replay policy.
type TrialDraftOut struct {
	DraftOut
	Legacy bool `json:"legacy"`
}

func unprocessable(msg string) error { return fail.WithStatus(422, msg) }
func badDraft(msg string) error      { return fail.WithStatus(400, msg) }

// BacktestDraft builds the optimization draft of a finished backtest from its stored configuration snapshot;
// inputs are the evidence of its comparison row.
func BacktestDraft(task *ormu.Task, snapshot string, inputs map[string]any) (DraftOut, error) {
	draft, start, end, err := OptimizeDraft(snapshot, task.StartAt, task.StopAt, task.Config != "")
	if err != nil {
		return DraftOut{}, unprocessable(err.Error())
	}
	if draft, _, err = RedactOptimize(draft); err != nil {
		return DraftOut{}, unprocessable("saved backtest configuration is invalid")
	}
	return DraftOut{Config: string(draft), Source: DraftSource{
		TaskID: task.ID, StartMS: start, EndMS: end,
		DataSource: Evidence(inputs["dataSource"]), StrategyVersion: Evidence(inputs["strategyVersion"]),
		ConfigFingerprint: inputs["configFingerprint"], InputFingerprint: inputs["inputFingerprint"],
	}}, nil
}

// RestoreBacktestDraft refills the redacted fields of an optimization request from the backtest snapshot.
func RestoreBacktestDraft(task *ormu.Task, snapshot string, configs map[string]string, paths []string) error {
	raw, _, _, err := OptimizeDraft(snapshot, task.StartAt, task.StopAt, task.Config != "")
	if err != nil {
		return unprocessable(err.Error())
	}
	return RestoreOptimize(configs, paths, raw)
}

// DataDraftArgs asks for a K-line backtest draft over one stored series.
type DataDraftArgs struct {
	Configs   map[string]string `json:"configs"`
	Paths     []string          `json:"paths"`
	SID       int32             `json:"sid" validate:"gt=0"`
	Timeframe string            `json:"timeframe" validate:"required"`
	StartMS   int64             `json:"start_ms" validate:"gt=0"`
	EndMS     int64             `json:"end_ms" validate:"gt=0"`
}

// DataDraftDeps are the server facts a data draft reads.
type DataDraftDeps struct {
	DataDir string
	Env     config.EnvPolicy // ${VAR} policy of the request-supplied configuration
	Symbols *catalog.Catalog
	// ProjectPath resolves an editor path; OpPath checks that the file may be read.
	ProjectPath func(string) (string, error)
	OpPath      func(file string) error
	Secrets     *DraftSecrets
}

// DataDraft builds the K-line backtest draft of one stored series from the workspace configuration.
func (d DataDraftDeps) DataDraft(args DataDraftArgs) (DraftOut, error) {
	if len(args.Configs) == 0 && len(args.Paths) == 0 {
		return DraftOut{}, badDraft("a data draft requires configuration inputs")
	}
	if len(args.Configs) == 0 {
		paths, err := DraftConfigPaths(args.Paths, func(path string) (string, error) {
			file, err := d.ProjectPath(path)
			if err == nil {
				err = d.OpPath(file)
			}
			return file, err
		})
		if err != nil {
			return DraftOut{}, err
		}
		args.Paths = paths
	}
	if args.StartMS >= args.EndMS {
		return DraftOut{}, badDraft("start must precede end")
	}
	if seconds, err := exgutils.TFToSecSafe(args.Timeframe); err != nil || seconds <= 0 {
		return DraftOut{}, badDraft("invalid K-line timeframe")
	}
	if d.Symbols == nil {
		return DraftOut{}, fail.WithStatus(503, "symbol registry is unavailable")
	}
	// the sid names the instrument; its market is the one the draft policies are narrowed to
	symbol := d.Symbols.BySID(args.SID)
	market := d.Symbols.MarketOf(symbol)
	if symbol == nil || market == nil {
		return DraftOut{}, fail.WithStatus(404, "symbol not found in the markets of this runtime")
	}
	if len(args.Paths) == 0 {
		args.Paths = slices.Sorted(maps.Keys(args.Configs))
	}
	dir, paths, err := runcfg.Prepare(d.ProjectPath, args.Configs, args.Paths)
	if err != nil {
		return DraftOut{}, badDraft("could not read data draft configuration")
	}
	defer os.RemoveAll(dir)
	spec, specErr := config.LoadSpec(&config.LoadOptions{Configs: paths, NoDefault: true, DataDir: d.DataDir, Env: d.Env}, false)
	if specErr != nil {
		return DraftOut{}, badDraft("invalid data draft configuration")
	}
	raw, yamlErr := spec.EffectiveYAML(false)
	if yamlErr != nil {
		return DraftOut{}, badDraft("could not resolve data draft configuration")
	}
	draft, err := DataDraft(raw, DataDraftWindow{Timeframe: args.Timeframe, StartMS: args.StartMS, EndMS: args.EndMS}, symbol.Symbol, market.Label)
	if err != nil {
		return DraftOut{}, badDraft("invalid data draft configuration: a time-series strategy is required")
	}
	draft, _, err = d.Secrets.Redact(draft)
	if err != nil {
		return DraftOut{}, err
	}
	return DraftOut{Config: string(draft), Source: DraftSource{SID: args.SID, Pair: symbol.Symbol, Timeframe: args.Timeframe,
		StartMS: args.StartMS, EndMS: args.EndMS, DataSource: map[string]any{
			"market": market.Label, "venue": market.DataVenueID(), "series": "kline",
			"namespace": Evidence(spec.View().Data)["namespace"],
		}}}, nil
}

// TrialDraftFrom builds the backtest draft of one trial from the optimization's stored configuration snapshot.
func TrialDraftFrom(secrets *DraftSecrets, task *ormu.Task, snapshot []byte, trial opt.WorkbenchTrial,
	dataSource func(cfg *config.Config, namespace any) map[string]any) (TrialDraftOut, error) {
	draft, err := TrialDraft(snapshot, trial)
	if err != nil {
		return TrialDraftOut{}, unprocessable("invalid optimization trial draft configuration")
	}
	draft, fingerprint, err := secrets.Redact(draft)
	if err != nil {
		return TrialDraftOut{}, err
	}
	source := DraftSource{TaskID: task.ID, TrialID: trial.ID, StartMS: trial.StartMS, EndMS: trial.EndMS,
		ConfigFingerprint: fingerprint}
	if spec, _, err := config.ParseStored(snapshot, "config.yml", config.EnvDisabled()); err == nil {
		cfg := spec.View()
		source.DataSource = dataSource(cfg, Evidence(cfg.Data)["namespace"])
	}
	return TrialDraftOut{DraftOut: DraftOut{Config: string(draft), Source: source}, Legacy: trial.ReplayPolicy == ""}, nil
}
