package opt

// Options are the inputs of the optimization and report tools (optimize, bt-opt, test-pickers, collect-opt,
// sim-bt, bt-result). A command line builds them from its flags; the Launcher passes them to the tool next to
// the config snapshot and the trial runner.
type Options struct {
	In  string // input file or directory (collect-opt, sim-bt, bt-result)
	Out string // output file or directory

	Sampler       string  // optimization method: tpe/bayes/random/cmaes/ipop-cmaes/bipop-cmaes
	SamplerSeed   int64   // random seed of the samplers (0 = unseeded)
	Rounds        int     // rounds per optimization job
	Concur        int     // policy groups optimized at the same time
	Parallel      int     // trials evaluated at the same time in this process (0 = min(cores, 8))
	EachPairs     bool    // optimize target by target
	Picker        string  // method for selecting targets from optimization results
	PairPicker    string  // pair picker of the optimization
	ReviewPeriod  string  // rolling runs: period the parameters are reviewed over
	RunPeriod     string  // rolling runs: period the optimized parameters stay in effect
	Alpha         float64 // EMA smoothing factor of rolling parameter adjustments
	WorkbenchSpec string  // Web workbench task spec (opt.WorkbenchOptions as JSON, or @file); empty outside it
}
