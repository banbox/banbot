package opt

import (
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"gopkg.in/yaml.v3"
)

func TestDeriveBacktestSnapshotResetsTrialAccountState(t *testing.T) {
	source := config.NewSnapshot(&config.Config{
		TimeRange: &config.TimeTuple{StartMS: 100, EndMS: 200},
		Accounts: map[string]*config.AccountConfig{
			config.DefAcc: {StakePctAmt: 100, StakeRate: 1.5},
		},
	})
	derived := deriveBacktestSnapshotForPolicies(source, nil)
	if derived == nil || derived.View() == source.View() {
		t.Fatal("trial did not receive an owned snapshot")
	}
	derived.View().Accounts[config.DefAcc].StakeRate = 2
	if got := source.View().Accounts[config.DefAcc].StakeRate; got != 1.5 {
		t.Fatalf("trial account configuration leaked into source snapshot: %v", got)
	}
}

func TestRunBayesReturnsFirstTrialError(t *testing.T) {
	runErr := errs.NewMsg(core.ErrRunTime, "trial backtest failed")
	calls := 0
	err := runBayes(4, []*core.Param{{Name: "period", Min: 1, Max: 10}}, func(map[string]float64) (float64, *errs.Error) {
		calls++
		return 0, runErr
	})
	if err != runErr {
		t.Fatalf("runBayes error = %v, want original trial error", err)
	}
	if calls != 1 {
		t.Fatalf("trial callback calls = %d, want 1", calls)
	}
}
func TestSortOptLogs(t *testing.T) {
	sortOptLogs("E:\\trade\\go\\bandata\\backtest\\opt_bearMacd.log")
}

func TestParseSectionTitlePreservesSlashPairs(t *testing.T) {
	name, dirt, tfStr, pairStr := parseSectionTitle("Demo:l/1h|4h/BTC/USDT:USDT|ETH/USDT:USDT")
	if name != "Demo" || dirt != "long" || tfStr != "1h|4h" || pairStr != "BTC/USDT:USDT|ETH/USDT:USDT" {
		t.Fatalf("parsed title = %q, %q, %q, %q", name, dirt, tfStr, pairStr)
	}
}

func TestFindSourcePolicyDistinguishesDirection(t *testing.T) {
	long := &config.RunPolicyConfig{
		Name:          "DirectionProbe",
		Dirt:          "long",
		RunTimeframes: []string{"1h"},
		Pairs:         []string{"BTC/USDT:USDT"},
		StopLoss:      "2%",
		StakeRate:     1.25,
	}
	short := &config.RunPolicyConfig{
		Name:          "DirectionProbe",
		Dirt:          "short",
		RunTimeframes: []string{"1h"},
		Pairs:         []string{"BTC/USDT:USDT"},
		StopLoss:      "6%",
		StakeRate:     0.75,
	}
	sources := []*config.RunPolicyConfig{long, short}

	if got, ambiguous := findSourcePolicy(sources, "DirectionProbe", "short", "1h", "BTC/USDT:USDT"); got != short || ambiguous {
		t.Fatalf("short section matched source %#v, want %#v", got, short)
	}
	if got, ambiguous := findSourcePolicy(sources, "DirectionProbe", "long", "1h", "BTC/USDT:USDT"); got != long || ambiguous {
		t.Fatalf("long section matched source %#v, want %#v", got, long)
	}
	any := &config.RunPolicyConfig{Name: "AnyProbe", Dirt: "any", RunTimeframes: []string{"1h"}}
	for _, dirt := range []string{"", "long", "short"} {
		if got, ambiguous := findSourcePolicy([]*config.RunPolicyConfig{any}, "AnyProbe", dirt, "1h", ""); got != any || ambiguous {
			t.Fatalf("any policy did not match %q section: %#v, ambiguous=%v", dirt, got, ambiguous)
		}
	}
	any.Name = long.Name
	if got, ambiguous := findSourcePolicy([]*config.RunPolicyConfig{any, long}, long.Name, "long", "1h", "BTC/USDT:USDT"); got != nil || !ambiguous {
		t.Fatalf("identity-free any/long match = %#v, ambiguous=%v", got, ambiguous)
	}
	if got, ambiguous := findSourcePolicy([]*config.RunPolicyConfig{any, long}, long.Name, "short", "1h", "BTC/USDT:USDT"); got != any || ambiguous {
		t.Fatalf("any policy did not cover missing short direction: %#v, ambiguous=%v", got, ambiguous)
	}
}

func TestFindSourcePolicyRejectsAmbiguousDirection(t *testing.T) {
	sources := []*config.RunPolicyConfig{
		{Name: "AmbiguousProbe", Dirt: "long", RunTimeframes: []string{"1h"}, StopLoss: "2%"},
		{Name: "AmbiguousProbe", Dirt: "long", RunTimeframes: []string{"1h"}, StopLoss: "6%"},
	}
	if got, ambiguous := findSourcePolicy(sources, "AmbiguousProbe", "long", "1h", ""); got != nil || !ambiguous {
		t.Fatalf("ambiguous section result = %#v, ambiguous=%v", got, ambiguous)
	}
	wildcards := []*config.RunPolicyConfig{
		{Name: "WildcardProbe", Dirt: "any", RunTimeframes: []string{"1h"}, StopLoss: "2%"},
		{Name: "WildcardProbe", Dirt: "any", RunTimeframes: []string{"1h"}, StopLoss: "6%"},
	}
	if got, ambiguous := findSourcePolicy(wildcards, "WildcardProbe", "short", "1h", ""); got != nil || !ambiguous {
		t.Fatalf("ambiguous wildcard result = %#v, ambiguous=%v", got, ambiguous)
	}
}

func TestCollectOptLogRejectsAmbiguousSourcePolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "opt.log")
	score := 1.0
	writeTrialRows(t, path, WorkbenchTrial{ID: "a1", Status: "ok", Params: map[string]float64{"p": 1}, Score: &score,
		Metrics: &TrialMetrics{Orders: 1}, Batch: 1, Seq: 1, Section: "AmbiguousProbe:l/1h/"})
	sources := []*config.RunPolicyConfig{
		{Name: "AmbiguousProbe", Dirt: "any", RunTimeframes: []string{"1h"}, StopLoss: "2%"},
		{Name: "AmbiguousProbe", Dirt: "long", RunTimeframes: []string{"1h"}, StopLoss: "6%"},
	}
	if _, err := collectOptLog([]string{path}, 0, "score", "", sources); err == nil || !strings.Contains(err.Error(), "multiple source run policies") {
		t.Fatalf("ambiguous collect error = %v", err)
	}
}

// writeTrialRows writes the structured trials of an optimize log, replacing earlier rows.
func writeTrialRows(t *testing.T, logPath string, rows ...WorkbenchTrial) {
	t.Helper()
	if err := os.WriteFile(logPath, []byte("# run hyper optimize: bayes, rounds: 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_ = os.Remove(logPath + TrialFileSuffix)
	for _, row := range rows {
		if err := appendWorkbenchRow(logPath+TrialFileSuffix, row); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCollectOptLogPreservesSourceIdentityAcrossCollapsedSections(t *testing.T) {
	dir := t.TempDir()
	detailDir := filepath.Join(dir, "detail")
	if err := os.Mkdir(detailDir, 0o755); err != nil {
		t.Fatal(err)
	}
	any := &config.RunPolicyConfig{
		Name:          "IdentityProbe",
		Dirt:          "any",
		RunTimeframes: []string{"1h"},
		Pairs:         []string{"BTC/USDT:USDT"},
		StopLoss:      "2%",
		StakeRate:     1.25,
		Filters:       []*config.CommonPairFilter{{Name: "VolumePairFilter", Items: map[string]interface{}{"limit": 1}}},
	}
	long := any.Clone()
	long.Dirt = "long"
	long.StopLoss = "6%"
	long.StakeRate = 0.75
	long.Filters[0].Items["limit"] = 2
	sources := []*config.RunPolicyConfig{any, long}

	path := filepath.Join(dir, "opt.log")
	writeTrialRows(t, path,
		identitySection(t, detailDir, any, "any-result", 2, 1, true, 1),
		identitySection(t, detailDir, long, "long-result", 1, 2, true, 2))

	winnerYAML, collectErr := collectOptLog([]string{path}, 0, "score", "", sources)
	if collectErr != nil {
		t.Fatal(collectErr)
	}
	assertIdentityWinners(t, winnerYAML)
}

func TestCollectOptLogUsesIndexedPathSourceIdentity(t *testing.T) {
	dir := t.TempDir()
	detailDir := filepath.Join(dir, "detail")
	if err := os.Mkdir(detailDir, 0o755); err != nil {
		t.Fatal(err)
	}
	any := &config.RunPolicyConfig{
		Name: "IndexedProbe", Dirt: "any", RunTimeframes: []string{"1h"}, Pairs: []string{"BTC/USDT:USDT"},
		StopLoss: "2%", StakeRate: 1.25,
	}
	long := any.Clone()
	long.Dirt, long.StopLoss, long.StakeRate = "long", "6%", 0.75
	sources := []*config.RunPolicyConfig{any, long}
	basePath := filepath.Join(dir, "opt.log")
	paths := optimizeLogPaths(basePath, len(sources))
	for i, source := range sources {
		writeTrialRows(t, paths[i], identitySection(t, detailDir, source, []string{"any-indexed", "long-indexed"}[i], float64(2-i), float64(i+1), false, 1))
	}
	hints := indexedLogSourceHints(basePath, []string{paths[1], paths[0]}, sources)
	winnerYAML, collectErr := collectOptLogWithHints([]string{paths[1], paths[0]}, 0, "score", "", sources, hints)
	if collectErr != nil {
		t.Fatal(collectErr)
	}
	var got struct {
		RunPolicy []*config.RunPolicyConfig `yaml:"run_policy"`
	}
	if err := yaml.Unmarshal([]byte(winnerYAML), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.RunPolicy) != 2 {
		t.Fatalf("indexed winner count = %d:\n%s", len(got.RunPolicy), winnerYAML)
	}
	for _, pol := range got.RunPolicy {
		switch pol.Params["origin"] {
		case 1:
			if pol.StopLoss != "2%" || pol.StakeRate != 1.25 {
				t.Fatalf("indexed any result used wrong source: %#v", pol)
			}
		case 2:
			if pol.StopLoss != "6%" || pol.StakeRate != 0.75 {
				t.Fatalf("indexed long result used wrong source: %#v", pol)
			}
		default:
			t.Fatalf("unexpected indexed winner source: %#v", pol)
		}
	}
}

func identitySection(t *testing.T, detailDir string, source *config.RunPolicyConfig,
	id string, score, origin float64, marker bool, batch int) WorkbenchTrial {
	t.Helper()
	info := &OptInfo{
		ID:       id,
		Score:    score,
		Params:   map[string]float64{"origin": origin},
		Ints:     map[string]bool{},
		BTResult: &BTResult{OrderNum: 1, PairGrps: []*RowItem{{Title: id}}},
	}
	info.dumpDetail(filepath.Join(detailDir, id+".json"))
	sectionPol := source.Clone()
	sectionPol.Dirt = "long"
	row := WorkbenchTrial{ID: id, Status: "ok", Params: info.Params, Score: &score, Metrics: &TrialMetrics{Orders: 1},
		Batch: batch, Seq: batch, Section: sectionPol.Key(), Detail: "detail/" + id + ".json"}
	if marker {
		row.Source = policySourceKey(source)
	}
	return row
}

func assertIdentityWinners(t *testing.T, winnerYAML string) {
	t.Helper()
	var got struct {
		RunPolicy []*config.RunPolicyConfig `yaml:"run_policy"`
	}
	if err := yaml.Unmarshal([]byte(winnerYAML), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.RunPolicy) != 2 {
		t.Fatalf("winner count = %d:\n%s", len(got.RunPolicy), winnerYAML)
	}
	for _, pol := range got.RunPolicy {
		switch pol.Params["origin"] {
		case 1:
			if pol.StopLoss != "2%" || pol.StakeRate != 1.25 || pol.Filters[0].Items["limit"] != 1 {
				t.Fatalf("any result used wrong source: %#v", pol)
			}
		case 2:
			if pol.StopLoss != "6%" || pol.StakeRate != 0.75 || pol.Filters[0].Items["limit"] != 2 {
				t.Fatalf("explicit long result used wrong source: %#v", pol)
			}
		default:
			t.Fatalf("unexpected winner source: %#v", pol)
		}
	}
}

func TestOptInfoToPolPreservesSourcePolicy(t *testing.T) {
	source := &config.RunPolicyConfig{
		Name:          "Demo",
		Filters:       []*config.CommonPairFilter{{Name: "VolumePairFilter", Items: map[string]interface{}{"limit": 12}}},
		TimeFrames:    "1h,4h",
		RunTimeframes: []string{"1h", "4h"},
		RefineTF:      "15m",
		MaxPair:       8,
		MaxOpen:       7,
		MaxSimulOpen:  3,
		OrderBarMax:   500,
		StakeRate:     1.75,
		StopLoss:      "2%",
		StratPerf:     &config.StratPerfConfig{Enable: true, MinOdNum: 6},
		Pairs:         []string{"BTC/USDT:USDT", "ETH/USDT:USDT"},
		Params:        map[string]float64{"threshold": 0.1},
		PairParams:    map[string]map[string]float64{"BTC/USDT:USDT": {"threshold": 0.2}},
		More:          map[string]interface{}{"custom_flag": true},
	}
	info := &OptInfo{Dirt: "short", Params: map[string]float64{"threshold": 0.003938123456789}, Score: 4.2}

	got := info.ToPol(source, 1, "Demo", "long", "4h", "BTC/USDT:USDT")
	if got.Index != 1 || got.Name != "Demo" || got.Dirt != "short" || got.Score != 4.2 {
		t.Fatalf("optimized identity not applied: %#v", got)
	}
	if got.RefineTF != "15m" || got.OrderBarMax != 500 || got.StakeRate != 1.75 || got.StopLoss != "2%" {
		t.Fatalf("source execution fields lost: %#v", got)
	}
	if !reflect.DeepEqual(got.Filters, source.Filters) || !reflect.DeepEqual(got.StratPerf, source.StratPerf) || !reflect.DeepEqual(got.More, source.More) {
		t.Fatal("source filter/performance/inline fields lost")
	}
	if !reflect.DeepEqual(got.RunTimeframes, []string{"4h"}) || !reflect.DeepEqual(got.Pairs, []string{"BTC/USDT:USDT"}) {
		t.Fatalf("optimized scope not applied: %#v", got)
	}
	if got.Params["threshold"] != 0.003938123456789 || got.PairParams != nil {
		t.Fatalf("optimized parameters not authoritative: %#v", got)
	}
	got.Filters[0].Items["limit"] = 99
	if source.Filters[0].Items["limit"] != 12 {
		t.Fatal("winner mutation changed source policy")
	}
}

func TestOptInfoLineKeepsShortestRoundTripParams(t *testing.T) {
	info := &OptInfo{
		Score: 4.2,
		Params: map[string]float64{
			"entry_threshold": 0.003938123456789,
			"huge":            math.MaxFloat64,
			"tiny":            math.SmallestNonzeroFloat64,
			"z_threshold":     1.7934,
		},
		Ints:     map[string]bool{},
		BTResult: &BTResult{OrderNum: 7},
		ID:       "replay",
	}
	line := info.ToLine()
	for i := 0; i < 10; i++ {
		if got := info.ToLine(); got != line {
			t.Fatalf("opt line is not deterministic:\nfirst: %s\nnext:  %s", line, got)
		}
	}
	wantText := "entry_threshold: 0.003938123456789, huge: 1.7976931348623157e+308, tiny: 5e-324, z_threshold: 1.7934"
	if !strings.Contains(line, wantText) {
		t.Fatalf("opt params are not shortest round-trip values:\n%s", line)
	}
}

// The trials file, not the text log, carries the replay parameters of a winner: they survive collect-opt bit-exact.
func TestTrialRowsRoundTripPreservesWinnerReplayParams(t *testing.T) {
	want := map[string]float64{
		"entry_threshold": 0.003938123456789,
		"huge":            math.MaxFloat64,
		"tiny":            math.SmallestNonzeroFloat64,
		"z_threshold":     1.7934,
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "detail"), 0o755); err != nil {
		t.Fatal(err)
	}
	info := &OptInfo{Score: 4.2, Params: want, Ints: map[string]bool{}, ID: "replay",
		BTResult: &BTResult{OrderNum: 7, PairGrps: []*RowItem{{}}}}
	info.dumpDetail(filepath.Join(dir, "detail", info.ID+".json"))
	score := 4.2
	logPath := filepath.Join(dir, "opt.log")
	writeTrialRows(t, logPath, WorkbenchTrial{ID: "replay", Status: "ok", Params: want, Score: &score,
		Metrics: &TrialMetrics{Orders: 7}, Batch: 1, Seq: 1, Section: "ReplayProbe/1h/BTC/USDT:USDT", Detail: "detail/replay.json"})
	winnerYAML, collectErr := collectOptLog([]string{logPath}, 0, "score", "", []*config.RunPolicyConfig{{
		Name:          "ReplayProbe",
		RunTimeframes: []string{"1h"},
		Pairs:         []string{"BTC/USDT:USDT"},
	}})
	if collectErr != nil {
		t.Fatal(collectErr)
	}
	var wrapper struct {
		RunPolicy []*config.RunPolicyConfig `yaml:"run_policy"`
	}
	if err := yaml.Unmarshal([]byte(winnerYAML), &wrapper); err != nil {
		t.Fatal(err)
	}
	if len(wrapper.RunPolicy) != 1 || !reflect.DeepEqual(wrapper.RunPolicy[0].Params, want) {
		t.Fatalf("collected winner YAML changed replay params:\n got: %#v\nwant: %#v\nYAML:\n%s", wrapper.RunPolicy, want, winnerYAML)
	}
}

func TestOptInfoLineNonFinitePolicy(t *testing.T) {
	info := &OptInfo{
		Params: map[string]float64{
			"nan":     math.NaN(),
			"neg_inf": math.Inf(-1),
			"pos_inf": math.Inf(1),
		},
		Ints:     map[string]bool{},
		BTResult: &BTResult{},
	}
	line := info.ToLine()
	if !strings.Contains(line, "nan: NaN, neg_inf: -Inf, pos_inf: +Inf") {
		t.Fatalf("unexpected non-finite encoding: %s", line)
	}
}

func TestMarshalOptimizeChildConfigPreservesPolicyAndOverrides(t *testing.T) {
	args := &config.CmdArgs{
		StakeAmount: 123.456789,
		StakePct:    0.123456789,
		TimeFrames:  []string{"15m", "1h"},
		Pairs:       []string{"BTC/USDT:USDT"},
		MaxPoolSize: 17,
	}
	pol := &config.RunPolicyConfig{
		Name:          "Demo",
		RunTimeframes: []string{"1h"},
		RefineTF:      "15m",
		OrderBarMax:   500,
		StakeRate:     1.75,
		StopLoss:      "2%",
		Params:        map[string]float64{"threshold": 0.003938123456789},
		More:          map[string]interface{}{"custom_flag": true},
	}
	data, err := marshalOptimizeChildConfig(args, pol, "1700000000", "1701000000")
	if err != nil {
		t.Fatal(err)
	}
	var got config.Config
	if err = yaml.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.TimeStart != "1700000000" || got.TimeEnd != "1701000000" || got.StakeAmount != args.StakeAmount || got.StakePct != args.StakePct {
		t.Fatalf("child root overrides lost:\n%s", data)
	}
	if !reflect.DeepEqual(got.RunTimeframes, args.TimeFrames) || !reflect.DeepEqual(got.Pairs, args.Pairs) {
		t.Fatalf("child scope overrides lost:\n%s", data)
	}
	if got.Database == nil || got.Database.MaxPoolSize != 17 || len(got.RunPolicy) != 1 {
		t.Fatalf("child database/policy lost:\n%s", data)
	}
	childPol := got.RunPolicy[0]
	if childPol.RefineTF != "15m" || childPol.OrderBarMax != 500 || childPol.StakeRate != 1.75 || childPol.StopLoss != "2%" || childPol.Params["threshold"] != 0.003938123456789 {
		t.Fatalf("child policy changed:\n%s", data)
	}
}

func TestOptimizeChildBaseArgsForwardsConfigSourcesWithoutInlineSecrets(t *testing.T) {
	args := &config.CmdArgs{
		OptRounds:   12,
		Sampler:     "bayes",
		EachPairs:   true,
		NoDefault:   true,
		DataDir:     t.TempDir(),
		Configs:     config.ArrString{"one.yml", "two.yml"},
		ConfigData:  "stake_amount: 42\nsecret_probe: do-not-log-inline\n",
		Picker:      "score",
		BTStrict:    true,
		BTStrictSet: true,
	}
	cmds, cleanup, err := optimizeChildBaseArgs(args, optSettings{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	joined := strings.Join(cmds, " ")
	if !strings.Contains(joined, "--no-default") || !strings.Contains(joined, "--datadir "+args.DataDir) || !strings.Contains(joined, "--config one.yml --config two.yml") {
		t.Fatalf("config source flags missing: %v", cmds)
	}
	if !strings.Contains(joined, "--bt-strict=true") {
		t.Fatalf("strict backtest flag missing: %v", cmds)
	}
	if strings.Contains(joined, "do-not-log-inline") {
		t.Fatalf("inline config leaked into child command: %v", cmds)
	}
	var inlinePath string
	for i := 0; i+1 < len(cmds); i++ {
		if cmds[i] == "--config" && strings.Contains(cmds[i+1], "ban_opt_parent_config") {
			inlinePath = cmds[i+1]
		}
	}
	data, readErr := os.ReadFile(inlinePath)
	if readErr != nil || string(data) != args.ConfigData {
		t.Fatalf("forwarded inline config = %q, err=%v", data, readErr)
	}
}

func TestOptimizeChildBaseArgsForwardsExplicitStrictFalse(t *testing.T) {
	cmds, cleanup, err := optimizeChildBaseArgs(&config.CmdArgs{
		OptRounds: 1, Sampler: "random", BTStrictSet: true,
	}, optSettings{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if !slices.Contains(cmds, "--bt-strict=false") {
		t.Fatalf("explicit false override missing: %v", cmds)
	}
}

func TestOptimizeChildBaseArgsOmitsUnsetStrictFlag(t *testing.T) {
	cmds, cleanup, err := optimizeChildBaseArgs(&config.CmdArgs{OptRounds: 1, Sampler: "random"}, optSettings{})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	for _, arg := range cmds {
		if strings.HasPrefix(arg, "--bt-strict") {
			t.Fatalf("unset strict backtest flag forwarded: %v", cmds)
		}
	}
}

func TestOptimizeChildArgsAreIsolated(t *testing.T) {
	base := make([]string, 1, 16)
	base[0] = "optimize"
	got := make([][]string, 3)
	configPaths := []string{"config-a", "config-b", "config-c"}
	outPaths := []string{"out-a", "out-b", "out-c"}
	var wg sync.WaitGroup
	for i := range got {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			got[i] = optimizeChildArgs(base, configPaths[i], outPaths[i])
		}(i)
	}
	wg.Wait()
	for i, args := range got {
		want := []string{"optimize", "--config", configPaths[i], "--out", outPaths[i]}
		if !reflect.DeepEqual(args, want) {
			t.Fatalf("child %d args = %v, want %v", i, args, want)
		}
	}
	if len(base) != 1 || base[0] != "optimize" {
		t.Fatalf("base command changed: %v", base)
	}
}

func TestCollectOptLogIncludesAllIndexedGroupOutputs(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "detail"), 0o755); err != nil {
		t.Fatal(err)
	}
	sources := []*config.RunPolicyConfig{
		{Name: "Alpha", RunTimeframes: []string{"1h"}},
		{Name: "Beta", RunTimeframes: []string{"1h"}},
		{Name: "Gamma", RunTimeframes: []string{"1h"}},
	}
	scores := []float64{1, 3, 2}
	ids := []string{"group-a", "group-b", "group-c"}
	paths := optimizeLogPaths(filepath.Join(dir, "opt.log"), len(sources))
	for i, source := range sources {
		info := &OptInfo{
			ID:       ids[i],
			Score:    scores[i],
			Params:   map[string]float64{"group": float64(i)},
			Ints:     map[string]bool{},
			BTResult: &BTResult{OrderNum: i + 1, PairGrps: []*RowItem{{Title: source.Name}}},
		}
		info.dumpDetail(filepath.Join(dir, "detail", ids[i]+".json"))
		score := scores[i]
		writeTrialRows(t, paths[i], WorkbenchTrial{ID: ids[i], Status: "ok", Params: info.Params, Score: &score,
			Metrics: &TrialMetrics{Orders: i + 1}, Batch: 1, Seq: 1, Section: source.Name + "/1h/", Detail: "detail/" + ids[i] + ".json"})
	}

	winnerYAML, collectErr := collectOptLog(paths, 0, "score", "", sources)
	if collectErr != nil {
		t.Fatal(collectErr)
	}
	var got struct {
		RunPolicy []*config.RunPolicyConfig `yaml:"run_policy"`
	}
	if err := yaml.Unmarshal([]byte(winnerYAML), &got); err != nil {
		t.Fatal(err)
	}
	wantOrder := []string{"Beta", "Gamma", "Alpha"}
	if len(got.RunPolicy) != len(wantOrder) {
		t.Fatalf("collected %d groups, want %d:\n%s", len(got.RunPolicy), len(wantOrder), winnerYAML)
	}
	for i, want := range wantOrder {
		if got.RunPolicy[i].Name != want {
			t.Fatalf("group %d = %s, want %s:\n%s", i, got.RunPolicy[i].Name, want, winnerYAML)
		}
	}
}

func TestOptimizeChildBaseArgsForwardsInternalSettingsWithoutEnvironment(t *testing.T) {
	spec := &WorkbenchOptions{Dir: t.TempDir(), Parameters: map[string]TrialParameter{"fast": {Values: []float64{1, 2}}}}
	cmds, cleanup, err := optimizeChildBaseArgs(&config.CmdArgs{OptRounds: 3, Sampler: "tpe"}, optSettings{workbench: spec, seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if !slices.Contains(cmds, "--data-prepared") {
		t.Fatalf("children must skip data preparation: %v", cmds)
	}
	i := slices.Index(cmds, "--sampler-seed")
	if i < 0 || cmds[i+1] != "7" {
		t.Fatalf("sampler seed not forwarded: %v", cmds)
	}
	i = slices.Index(cmds, "--workbench-spec")
	if i < 0 || !strings.HasPrefix(cmds[i+1], "@") {
		t.Fatalf("workbench spec must be passed as a file: %v", cmds)
	}
	got, parseErr := ParseWorkbenchSpec(cmds[i+1])
	if parseErr != nil || !reflect.DeepEqual(got, spec) {
		t.Fatalf("workbench spec round trip = %+v, %v", got, parseErr)
	}
	cleanup()
	if _, statErr := os.Stat(cmds[i+1][1:]); !os.IsNotExist(statErr) {
		t.Fatalf("spec file survived cleanup: %v", statErr)
	}
}

func TestRunGOptunaRejectsUnknownSampler(t *testing.T) {
	err := runGOptuna("nope", 0, 1, []*core.Param{{Name: "p", Min: 1, Max: 2}}, func(map[string]float64) (float64, *errs.Error) { return 0, nil })
	if err == nil || !strings.Contains(err.Error(), "invalid sampler") {
		t.Fatalf("unknown sampler error = %v", err)
	}
}

func TestRunGOptunaSeedIsDeterministic(t *testing.T) {
	run := func(seed int64) []float64 {
		var got []float64
		err := runGOptuna("random", seed, 5, []*core.Param{{Name: "p", Min: 1, Max: 100}}, func(params map[string]float64) (float64, *errs.Error) {
			got = append(got, params["p"])
			return params["p"], nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if a, b := run(3), run(3); !reflect.DeepEqual(a, b) {
		t.Fatalf("same seed gave different trials: %v vs %v", a, b)
	}
	if a, b := run(3), run(4); reflect.DeepEqual(a, b) {
		t.Fatalf("different seeds gave the same trials: %v", a)
	}
}

// Union evaluations, section order and the long/short main sections are rebuilt from the structured rows.
func TestCollectOptLogRebuildsLongShortUnionFromTrials(t *testing.T) {
	dir := t.TempDir()
	detail := filepath.Join(dir, "detail")
	if err := os.Mkdir(detail, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"l1", "s1", "u1"} {
		(&OptInfo{ID: id, Params: map[string]float64{}, Ints: map[string]bool{}, BTResult: &BTResult{OrderNum: 1, PairGrps: []*RowItem{{Title: id}}}}).
			dumpDetail(filepath.Join(detail, id+".json"))
	}
	f := func(v float64) *float64 { return &v }
	source := &config.RunPolicyConfig{Name: "Duo", Dirt: "any", RunTimeframes: []string{"1h"}}
	key := policySourceKey(source)
	logPath := filepath.Join(dir, "opt.log")
	// the union row was recorded after the "both" section of the optimize run
	writeTrialRows(t, logPath,
		WorkbenchTrial{ID: "l1", Status: "ok", Params: map[string]float64{"x": 1}, Score: f(1), Metrics: &TrialMetrics{Orders: 10}, Batch: 1, Seq: 1, Section: "Duo:l/1h/", Source: key, Detail: "detail/l1.json"},
		WorkbenchTrial{ID: "s1", Status: "ok", Params: map[string]float64{"x": 2}, Score: f(1), Metrics: &TrialMetrics{Orders: 10}, Batch: 1, Seq: 2, Section: "Duo:s/1h/", Source: key, Detail: "detail/s1.json"},
		WorkbenchTrial{ID: "b1", Status: "failed", Error: "boom", Batch: 1, Seq: 3, Section: "Duo/1h/", Source: key},
		WorkbenchTrial{ID: "u1", Status: "ok", Params: map[string]float64{}, Score: f(2), Metrics: &TrialMetrics{Orders: 10}, Batch: 1, Seq: 4, Phase: "union", Source: key, Detail: "detail/u1.json"},
	)
	out, err := collectOptLog([]string{logPath}, 0, "score", "", []*config.RunPolicyConfig{source})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		RunPolicy []*config.RunPolicyConfig `yaml:"run_policy"`
	}
	if yerr := yaml.Unmarshal([]byte(out), &got); yerr != nil {
		t.Fatal(yerr)
	}
	if len(got.RunPolicy) != 2 || got.RunPolicy[0].Dirt != "long" || got.RunPolicy[1].Dirt != "short" ||
		got.RunPolicy[0].Params["x"] != 1 || got.RunPolicy[1].Params["x"] != 2 {
		t.Fatalf("union of long and short not selected:\n%s", out)
	}
}

func TestCollectOptLogRequiresTrialRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "opt.log")
	if err := os.WriteFile(path, []byte("loss: 1.00 \t\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := collectOptLog([]string{path}, 0, "score", "", nil); err == nil {
		t.Fatal("a text-only log must not be collected")
	}
}

func TestPickFromExistsIgnoresLogsWithoutTrials(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "opt_1.log")
	if err := os.WriteFile(path, []byte("# text only\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := pickFromExists(path, "score", "", nil); got != "" || err != nil {
		t.Fatalf("log without trials counted as cache: %q, %v", got, err)
	}
	score := 1.0
	writeTrialRows(t, path, WorkbenchTrial{ID: "x", Status: "ok", Params: map[string]float64{"p": 1}, Score: &score,
		Metrics: &TrialMetrics{Orders: 1}, Batch: 1, Seq: 1, Section: "Cache/1h/"})
	if _, err := pickFromExists(path, "score", "", nil); err != nil && strings.Contains(err.Error(), "trials") {
		t.Fatalf("cached log not read: %v", err)
	}
}
