package config

type ArrString []string

func (i *ArrString) String() string {
	return "my string representation"
}

func (i *ArrString) Set(value string) error {
	*i = append(*i, value)
	return nil
}

type CmdArgs struct {
	ExplicitFlags map[string]bool // Only flags supplied by the caller override explicit zero/empty YAML values.
	Configs       ArrString
	ConfigData    string
	Logfile       string
	BufferedLog   bool // Batch log lines into few writes (flushed within 100ms and on close); set by explicit backtests. 日志批量写出
	DataDir       string
	NoCompress    bool
	NoDefault     bool
	LogLevel      string
	TimeRange     string
	TimeStart     string
	TimeEnd       string
	RawTimeFrames string
	TimeFrames    []string
	StakeAmount   float64
	StakePct      float64
	RawPairs      string
	Pairs         []string
	Market        string // optional market label of a runtime with several markets, for tools that act on one market
	RawTables     string
	Tables        []string
	Force         bool
	WithSpider    bool
	AutoCompact   bool
	Medium        string
	MaxPoolSize   int
	InPath        string
	PrgOut        string
	OutPath       string
	OutType       string // output data type
	AdjType       string // adjustment type: 复权类型: pre,post,none
	TimeZone      string
	ExgReal       string
	OptRounds     int    // Hyperparameter optimization single task execution round 超参数优化单任务执行轮次
	Concur        int    // Number of policy groups optimized at the same time 超参数优化同时进行的策略组数量
	Parallel      int    // Trials evaluated at the same time in-process (0 = min(cores, 8)) 进程内同时评估的试验数量
	Sampler       string // Hyperparameter optimization methods 超参数优化的方法: tpe/bayes/random/cmaes/ipop-cmaes/bipop-cmaes
	EachPairs     bool   // Execute target by target 逐个标的执行
	SamplerSeed   int64  // random seed of the goptuna samplers
	// WorkbenchSpec is the Web workbench task spec (opt.WorkbenchOptions as JSON, or @file); empty outside the workbench.
	WorkbenchSpec string
	// OrderLifecycle writes order-lifecycle.jsonl next to a time-series backtest report.
	OrderLifecycle bool
	ReviewPeriod   string  // During continuous parameter adjustment and backtesting, the period of parameter adjustment review 持续调参回测时，调参回顾的周期
	RunPeriod      string  // During continuous parameter adjustment and backtesting, the effective running period after parameter adjustment 持续调参回测时，调参后有效运行周期
	Picker         string  // Method for selecting targets from multiple hyperparameter optimization results 从多个超参数优化结果中挑选目标的方法
	Alpha          float64 // the smoothing factor of calculate EMA 计算EMA的平滑因子
	PairPicker     string  // pairs picker for hyper opt
	InType         string  // Input file data type 输入文件的数据类型
	RunEveryTF     string  // run once every n timeframe
	BatchSize      int
	Listen         string // data-server gRPC listen address (empty: :6789)
	MaxMsgMB       int    // data-server gRPC message limit in MiB (0: 100)
	Separate       bool   // Used for backtesting. When true, the strategy combination is tested separately. 用于回测，true时策略组合单独测试

	BTStrict    bool
	BTStrictSet bool
	NetDisable  bool
	CPUProfile  bool
	MemProfile  bool

	Inited   bool
	DeadLock bool
}
