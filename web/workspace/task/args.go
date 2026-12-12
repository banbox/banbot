package task

import (
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Backtest task arguments are stored in task.Args as the space separated `--flag value` command line
// handed to the `backtest` subcommand. Only the double-dash form is understood; rows written by
// older versions with single-dash flags are rewritten once by MigrateLegacyArgs.
const (
	flagOut      = "--out"
	flagConfig   = "--config"
	flagSeparate = "--separate"
)

// BacktestArgs builds the stored command line of a backtest task: reports go to outPath, the
// configuration is read from configPath alone and progress lines are prefixed with "uiPrg: ".
func BacktestArgs(outPath, configPath string, separate bool) string {
	args := fmt.Sprintf("%s %s --prg uiPrg --no-default %s %s", flagOut, outPath, flagConfig, configPath)
	if separate {
		args = flagSeparate + " " + args
	}
	return args
}

// ArgsSeparate reports whether stored backtest args ask for one report per policy.
func ArgsSeparate(args string) bool {
	return slices.Contains(strings.Fields(args), flagSeparate)
}

// RerunArgs preserves the recorded flags of a backtest, changing only the output and config
// destinations to newPath. An empty original yields fallback. A recorded "/run" output suffix is
// kept only when fallback also uses it (the unified factor engine reserves a run directory).
func RerunArgs(original, newPath, fallback string) (string, error) {
	if original == "" {
		return fallback, nil
	}
	args := strings.Split(original, " ")
	output, input := false, false
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case flagOut, flagConfig:
			if i+1 >= len(args) || !strings.HasPrefix(args[i+1], "$backtest/") {
				return "", fmt.Errorf("invalid recorded backtest %s path", args[i])
			}
			if args[i] == flagOut && !output {
				suffix := ""
				if strings.HasSuffix(args[i+1], "/run") && strings.Contains(fallback, flagOut+" "+newPath+"/run ") {
					suffix = "/run"
				}
				args[i+1], output = newPath+suffix, true
			} else if args[i] == flagConfig && !input {
				args[i+1], input = newPath+"/config.yml", true
			} else {
				return "", fmt.Errorf("duplicate recorded backtest flag %s", args[i])
			}
			i++
		}
	}
	if !output || !input {
		return "", errors.New("recorded backtest is missing --out or --config")
	}
	return strings.Join(args, " "), nil
}

// Optimization tasks store their command line as a JSON array (see OptimizeArgs).
const (
	// CommandOptimize runs one optimization over the whole time range.
	CommandOptimize = "optimize"
	// CommandRolling runs rolling backtests with an optimization per review window.
	CommandRolling = "bt-opt"
)

// OptimizeArgs builds the stored arguments of an optimization task. A review/run period pair
// selects the rolling command.
func OptimizeArgs(rounds int, sampler string, concurrency int, picker, reviewPeriod, runPeriod string) []string {
	command := CommandOptimize
	var rolling []string
	if reviewPeriod != "" || runPeriod != "" {
		command = CommandRolling
		rolling = []string{"--review-period", reviewPeriod, "--run-period", runPeriod}
	}
	return append([]string{command, "--opt-rounds", strconv.Itoa(rounds), "--sampler", sampler,
		"--concur", strconv.Itoa(concurrency), "--picker", picker, "--no-default"}, rolling...)
}

// OptimizeRunArgs completes stored optimization arguments with the configuration file and the
// log path of one execution. It rejects commands other than the two optimization commands.
func OptimizeRunArgs(stored []string, configPath, resultsDir string) ([]string, error) {
	if len(stored) == 0 || (stored[0] != CommandOptimize && stored[0] != CommandRolling) {
		return nil, errors.New("invalid optimization command")
	}
	args := append(slices.Clone(stored), flagConfig, configPath)
	if stored[0] == CommandOptimize {
		args = append(args, flagOut, filepath.Join(resultsDir, "opt.log"))
	}
	return args, nil
}
