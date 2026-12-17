---
title: "因子与截面 API"
---

本页介绍 `factor/core`（别名 `fcore`）、`factor/portfolio`（别名 `fportfolio`）、`factor/expr`、`factor/research` 和 `factor/runner`。配置和可运行流程见 [多因子与截面策略](../guide/factor.md)。

根命令 `backtest` / `trade` 从同一 YAML `Spec` 调度因子、时序或混合策略；根命令 `research`、`validate --spec`、`explain --spec` 与 `data archive` 分别提供研究、独立表达式编译和归档转换。下述 API 用于把因子引擎嵌入自己的 Go 程序。

| 包 | 主要组件 | 边界 |
| --- | --- | --- |
| factor/core、factor/portfolio | Plan、Session、Batch、VersionStore、Snapshot、Universe、RoundBarrier、TargetPortfolio、PortfolioTarget、PortfolioPolicy | 冻结可见数据与计算、持仓生命周期提案，不管理交易所 |
| factor/expr | Spec、Compile、CompileNodes、Diagnose、CloneSpec | 启动编译声明；完整校验包括未使用声明 |
| factor/research | ComboSpec、ICHistory、LabelQueue、ManifestSpec、模型/风险/实验接口 | 成熟标签、历史统计和研究产物与当期推理分离 |
| factor/backtest | Book | weights 近似数量账本，支持 allocation，不替代 execution 账户 |
| factor/runner | Config、Run、NewLive、ComputationGroup | replay/live 驱动 |
| factor/account | AccountSink | 向共享账户投递目标 |

## 常见技术指标

技术指标、订单流和波动率估计函数在 Go 构造函数与表达式 DSL 中同名对应（如 `ATR` 对 `ts.atr`），都支持 `Plan.Batch` 与持续推进的 `Session`。覆盖均线与自适应滤波（SMA/RMA/WMA/DEMA/TEMA/HMA/KAMA/ALMA/TRIMA/ER/Kalman1D/Hurst）、动量与通道（RSI/ROC/MOM/CCI/MACD/BBands/Stoch/WillR/ATR/ADX/DMI/Aroon/Vortex/Donchian/Keltner/Supertrend/SAR/STC/Ichimoku/CHOP/NATR）、成交量与订单流（VWMA/OBV/MFI/CMF/ADL/ADOSC/VolumeDelta/CVD/RollingCVD/TakerBuyRatio）以及 OHLC 波动率（ParkinsonVol/GarmanKlassVol/YangZhangVol）。算子名与参数见[指南的算子速查](../guide/factor.md#表达式算子速查)，公式、预热长度和缺失数据规则见[常见技术指标](https://github.com/banbox/banbot/blob/main/doc/factor_indicators.md)。

`MACD(price,12,26,9)` 返回 line、signal、hist，DSL 分别写 `ts.macd`、`ts.macd_signal`、`ts.macd_hist`，每次显式传入四个参数；`BBands(price,20,2,2)` 返回 upper、middle、lower。周期为 `[1,10000]` 的整数，MACD 要求 fast < slow，布林带倍数为有限非负数。`ROC` 返回百分比，`Return` 返回比例。指标仅在全部输入有效时推进一次，无效原因和原始 `DataSeries.Values` 的字段类型/NULL 语义继续保留；窗口按有效元组计数，跨周期需显式 asof 采样。

其他逐点与截面构造函数包括 `Where`、`Clip`、`Sign`、`Gt/Ge/Lt/Le`、`TsSum/TsRank/TsSkew/TsKurt/TsSlope/TsRSquare/TsCorr/TsCov/TsBeta`、`PctRank`、`CsMean/CsSum`、`SectorDemean/SectorZScore`、`QuantileGroupDemean/ZScore/Rank/PctRank`，以及跨周期与基准读取 `AsOfNode`、`SubTF`、`RefAssetField`、`AsOfRefAssetField`、`AsOfField`。

## 注册与编译 {#register}

包级 `runner.Register*` 函数都作用于进程级默认注册表 `runner.Default()`（CLI 入口使用它）；需要隔离的嵌入方和测试用 `runner.NewRegistry(runner.DefaultBuiltins())`（或 `NewDefaultRegistry()`）创建自己的 `*runner.Registry`，调用同名方法并设置 `Config.Registry`，`Registry.Install(runner.Registration)` 安装预构造的注册项。

`runner.RegisterDefinition(name string, builder runner.DefinitionBuilder) error` 注册 Go 图；`DefinitionBuilder` 是 `func(runner.Config) (*fcore.Plan, research.ComboSpec, error)`。同名重复注册失败。内置定义为 momentum-vol。

`runner.RegisterPortfolioBuilder(name string, builder runner.PortfolioBuilder) error` 注册自定义目标生成器；`PortfolioBuilder` 是 `func(fcore.Frame, fcore.Universe, fportfolio.PortfolioSpec, research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error)`，接受冻结的推理结果与预算证据，不接触标签。唯一版本名不能使用保留的 top-bottom-k-v1。`research.PortfolioDefinition` 是策略配置中组合部分的值：`Builder`、`BuilderConfigHash`、`K`、`LongNotional`/`ShortNotional`、`LongMinScore`/`ShortMaxScore`、`UnfilledSlotPolicy`、`AssetCap`、`DriftThreshold`、`Mode`、`Policy`/`PolicyParams`，以及 `Rebalance`、`Selection`、`Holding`、`Transition`、`Allocation`、`Universe` 配置块；返回的目标用 `fportfolio.NewTargetPortfolio(spec, targets map[int32]float64)` 构造。

`runner.RegisterPortfolioPolicy(name string, factory runner.PortfolioPolicyFactory) error` 注册完整有状态策略，名称须带版本（例如 `my-policy-v1`），同名注册失败。每个 run/策略调用工厂获得独立实例；内置名称为 `lifecycle-v1`。builder 生成理想组合，policy 根据真实持仓与在途证据形成可接纳目标。显式 builder 未配置 allocation 时保留其理想权重。

`runner.CompileDefinition(c runner.Config)` 与 replay/live 使用相同定义解析。表达式 Config.Expressions 与 Plan/Definition 互斥。节点的 schema、缺失策略和版本构成可复现图身份。

`expr.Diagnose(spec expr.Spec) []expr.Diagnostic` 做与 `expr.CompileNodes` 相同的编译并返回定位到声明的问题，不读数据库：`Diagnostic{Severity, Code, Path, Line, Column, Message}`，`Severity` 为 `error` 或 `warning`，`Path` 指向声明（`outputs.alpha`、`lets.z`、`bindings.kline`、`params.k`），`Line`/`Column` 是该声明文本内从 1 起的位置，问题属于声明本身时为 0。编译在首个错误处停止，因此至多返回一个错误；编译通过时返回警告（如 `unknown_field`），规范无问题时为空。

## 可编译的 Go definition

把以下代码放入自己的策略项目入口，编译后才能使用 CodeMomentumV1。它包含两列原生因子输出并明确处理注册错误：

```go
package main

import (
    "fmt"
    "github.com/banbox/banbot/cli"
    fcore "github.com/banbox/banbot/factor/core"
    "github.com/banbox/banbot/factor/research"
    "github.com/banbox/banbot/factor/runner"
)

func buildMomentum(c runner.Config) (*fcore.Plan, research.ComboSpec, error) {
    if c.Factor.Source == "" || c.Factor.Field == "" || c.Factor.TimeFrame == "" || c.Factor.Window < 2 {
        return nil, research.ComboSpec{}, fmt.Errorf("source, field, timeframe and window >= 2 are required")
    }
    price := fcore.Positive(fcore.Field(c.Factor.Source, c.Factor.Field, c.Factor.TimeFrame))
    returns := fcore.Return(price, c.Factor.Window)
    plan, err := fcore.New().
        Add("momentum", fcore.ZScore(returns)).
        Add("momentum_rank", fcore.Rank(returns)).
        Compile()
    return plan, research.ComboSpec{
        Method: research.Equal,
        Columns: []string{"momentum", "momentum_rank"},
    }, err
}

func main() {
    if err := runner.RegisterDefinition("CodeMomentumV1", buildMomentum); err != nil {
        panic(err)
    }
    cli.RunCmd()
}
```

YAML 用下段替换内置策略的 policy，其他市场、历史数据和执行设置仍需提供。definition 与 expressions 互斥：

```yaml
run_policy:
  - name: custom_momentum
    engine: factor
    run_timeframes: [1h]
    params: {window: 24, k: 1}
    definition: CodeMomentumV1
```

## 简化注册与统计套利

`runner.RegisterFactor(name string, build func(runner.FactorContext) (runner.FactorSpec, error)) error` 注册简单截面因子。`FactorContext` 提供 `Open/High/Low/Close/Volume/Quote/BuyVolume`、`Field`、`SourceField`、`RefField`、`RefSourceField`、`SubTF`、`SectorCode` 等节点构造方法（说明见[指南](../guide/factor.md#截面因子-一次注册)），`Params` 读取参数；注册调用和 builder 中的 `Params.Err()` 都需检查。`FactorSpec.Outputs` 为命名节点，省略 Combine 时等权合成。

统计套利注册函数在包 `factor/strategies/statarb`（别名 `fstatarb`），首参为 `*runner.Registry`（进程级默认注册表为 `runner.Default()`）；详见[统计套利与期现](../guide/statarb.md)：

| 函数 | 说明 |
| --- | --- |
| `RegisterPairs(rg *runner.Registry, name string, build func(*runner.Params) (fstatarb.PairsSpec, error)) error` | 固定配对；每次运行创建独立 builder 与统计状态 |
| `RegisterRollingPairs(rg *runner.Registry, name string, build func(*runner.Params) (fstatarb.RollingPairsSpec, error)) error` | 形成期加交易期的滚动重选配对 |
| `RegisterBaskets(rg *runner.Registry, name string, spec fstatarb.BasketsSpec) error` / `RegisterBasketsParams(rg *runner.Registry, name string, build func(*runner.Params) (fstatarb.BasketsSpec, error)) error` | 2 到 12 腿协整篮子 |
| `RegisterResidualStatArb(rg *runner.Registry, name string, spec fstatarb.ResidualStatArbSpec) error` / `RegisterResidualStatArbParams(...)` | PCA / 基准残差 s-score |
| `BuildBasketsRegistration`、`BuildBasketsParamsRegistration`、`BuildResidualStatArbRegistration`、`BuildResidualStatArbParamsRegistration` | 返回 `runner.Registration`，可在不写全局注册表时构造并测试 |

`Params` 提供 `Float`、`Int`、`Bool`、`Err`、`Unused`，没有字符串读取方法。`fstatarb.Pair{Y, X}` 使用与运行时一致的标准 symbol。

`factor/stat`（包名 `stat`）的 `stat.NewRollingSpread(window int) (*RollingSpread, error)` 的 `Observe(x, y float64) (stat.SpreadPoint, bool)` 消费两个对数价格；`stat.NewBandTrader(cfg BandConfig) (*BandTrader, error)` 的 `Step(z float64) int` 返回 -1/0/+1。每个价差使用独立实例。它们不依赖任何引擎，只计算统计量与方向，不会创建订单，也不证明协整、成交同步或盈利。

`RegisterPortfolioFactory(name string, factory PortfolioFactory, validators ...PortfolioValidator)` 用于带可变状态的自定义组合。validator 只校验配置，不能借用账户或启动工作；`PreparePortfolioConfig` 在预检后为一次运行创建实例，不能把实例复用到另一轮回测。配对缺腿时会请求平仓并暂停；窗口内完全无数据且被标记不可用的配对会整次跳过，预算不转给其他配对。

## 配置所有权

`runner.CloneConfig(c Config) (Config, error)` 复制 chunks、snapshot 的 Universe 列表和 maps、expressions、combo、manifest 和 execution instruments。顺序、重复项、nil/空容器区别保留；一次 JSON 序列化校验保留 NaN/Inf 拒绝。

Plan、ComputationGroup、PortfolioBuilder、PolicyContext、HistoricalInput、ObserveBatch 和内部 timeline 保持借用身份，不创建账户或读输入。复制不代替 ValidateReplayConfig/ValidateLiveConfig；借用 owner 应在所有 driver Join 后释放资源。expr.CloneSpec、research.CloneComboSpec、research.CloneManifestSpec 提供对应配置容器复制，policy 配置中的 maps、覆盖指针和 policy_params 也拥有副本。

## 生命周期提案与目标

```go
type PortfolioPolicy interface {
    Propose(fportfolio.PortfolioContext, json.RawMessage) (fportfolio.PortfolioProposal, error)
}
```

这是 `fportfolio.PortfolioPolicy` 的接口签名。`PortfolioContext` 提供冻结 Frame/Universe、理想组合、PortfolioSpec、策略 NAV、只读 Positions、Marks、StateVersion、LedgerCursor 和 Previous。`Config.PolicyContext` 可补充当时可见的 Groups、Volatility、Beta、ForceExit、RebalanceDue、HoldingRules 和 TransitionRules。资产显式 `by_asset` 覆盖优先于 resolver 规则，再回退默认规则。参数产物先通过 `research.ResolveParameters` 验证 hash、manifest、训练截止和可用时间。

`PositionEvidence.FirstFillTime` 与 `FillEvents` 来自真实成交；目标生成、接纳、订单提交不增加持仓年龄。`PortfolioProposal` 返回 Target、NextState、Reasons、AcceptanceID 和需取消增仓的 ReconcileSIDs。NextState 必须是合法 JSON，大小受 `fportfolio.MaxPortfolioStateBytes` 限制；自定义 opaque JSON 不套用内置 LifecycleState schema。没有目标但改变 checkpoint 的提案也必须有 AcceptanceID。

`fportfolio.NewPortfolioTarget(spec, allocations)` 创建版本 1、内容寻址的不可变目标；getter 返回拥有副本。每个 SID 的 Allocation 使用有限普通十进制字符串 Value，Basis 为：

| Basis | 含义 |
| --- | --- |
| `nav-fraction` | 有符号策略 NAV 权重 |
| `absolute-quantity` | 有符号标准资产数量，不是合约张数 |

Full 将遗漏的旧资产目标归零；Patch 保留遗漏目标。身份包含策略、账户、预算、计划序号、冻结快照和有效窗口，policy 不能修改已冻结身份。`PortfolioTargetFromWeights` 把 TargetPortfolio 权重组合转换为目标；`AsWeightPortfolio` 仅接受纯权重目标，绝对数量不能隐式降级。消费数量目标的输出须实现 `runner.AllocationOutput`；JSONL 使用 `allocation-decision` / `allocation-accepted`。

`runner.PolicySink` 提供 `PolicyEvidence` 和 `AcceptProposal`。weights 的 Book 自带证据与接纳；events/live 由账户 owner 提供。纯 research 没有默认持仓账本，显式开启 policy 时嵌入调用者必须提供 allocation-capable PolicySink；普通 CLI `research` 不能仅靠 YAML 获得此能力。

接纳在 owner 内原子提交计划、目标和 checkpoint，并校验 StateVersion/LedgerCursor；证据变化则使用同一冻结 Frame 重新提案。无交易状态更新也走事务。重复接纳校验内容，冲突拒绝；恢复读取持久序号、checkpoint、前目标及成交来源。接纳后发送失败仍保留已接纳 receipt，不能回滚状态或伪造成交。

实盘执行范围保留实际持仓、在途订单和活跃 cohort 的执行价格/funding 订阅。退出选股池不会丢弃尾仓；归零且结算后才释放。cohort 记录聚合执行贡献并支持守恒的内部净额转移；不提供独立逐批 execution lot、严格逐批成交期限和逐批 PnL。

内置配置默认值、模式及示例见[生命周期指南](../guide/factor.md#独立调仓与持仓生命周期)。未显式启用 policy 时，直接使用 builder 输出的纯权重目标，配置身份不含 policy。

## 多期限与历史合成

`ManifestSpec.Labels` 可声明多个 executable-return horizon，各自捕获执行价、成熟并报告未完成标签，共享冻结 Frame、有界队列。`ComboSpec.Label` 指定历史权重使用的标签；多标签省略时选择最短 horizon，同期限按名称排序，选择纳入 manifest；单标签省略保留原身份。

除 equal/fixed/history-ic 外，支持 history-rank-ic、history-icir、history-rank-icir 和 history-ewma。MinSamples 是历史截面数，MinPairs 是每截面有效资产对数；MinConfidence 是未经重叠调整的均值/标准误门槛。Decay 为 EWMA alpha，零值取 0.2；Direction 默认 signed，可选 positive；Fallback 默认 equal，可选 fixed/error。入库与选权重均检查决策时间、成熟和可见性。live 没有实时成熟历史 provider，拒绝全部 history 方法。

`ColumnMetrics.RankAutocorrelation` 比较相邻参考截面，`Decay()` 提供分期限 IC；Accumulator 独立维护 column/label 顺序，允许较旧长周期样本晚于较新短周期样本成熟。重叠收益显著性使用 `research.HACMean(values, lag)`，lag 需按实际采样/持有周期选择。

`research.Analysis{SchemaVersion, Quantiles, Strategies}` 是一次因子运行的单因子分析：逐策略、因子列与标签期限的 IC、RankIC、IR，各因子值分位的平均标签收益和最高分位的换手，由运行期间的逐决策评估报告经同一个 `Accumulator` 汇总，均值与 IR 等于 `run.json` 的 `Summary`；不可得的数字为 null 而不是 0。`research.BuildStrategyAnalysis(strategyID string, reports []Report) (StrategyAnalysis, error)` 构建单个策略的部分，命令 `tool factor-analysis RUN_DIR --json` 输出整个结构（[载荷](../guide/cli_json.md#bot-tool-factor-analysis-json)）。

## 原生 Go 研究扩展

| API | 用途与边界 |
| --- | --- |
| `fcore.RobustZScore` / `MADWinsorize` / `MultiResidual` / `WeightedResidual` | Reference 池的稳健变换、多暴露 OLS/WLS；对应表达式见[指南](../guide/factor.md#稳健表达式与研究扩展) |
| `runner.ScanPortfolioTrials` | 有上限、独立配置/状态的组合扫描，不能把全样本最优带入过去 |
| `research.SelectParameters` / `ResolveParameters` | episode 独立样本、组/全局收缩和 PIT 参数产物；候选参数纳入内容 hash |
| `research.Models`（`NewModels` / `DefaultModels`）的 `Register` / `Fit` / `Restore` | 每次 fit 创建 trainer，Predictor 只接特征；内置含截距 ridge/OLS，ridge 不惩罚截距 |
| `VisibleTrainingRows` / `RollingWindows` | 决策时特征可见、标签成熟、purge/embargo 与有界滚动窗口 |
| `Models.Publish` / `Models.Load` | 临时文件、Sync/Rename 发布，恢复验证内容 hash 与 PIT；不是自动线上训练服务 |
| `runner.RegisterModelPortfolioBuilder` | 注册已发布模型选股 builder，配置 hash 纳入 StrategyHash；无可见模型时跳过新目标 |
| `risk.EstimateCovariance` / `risk.Optimize`（`pkg/stats/risk`） | 对角/收缩协方差、PSD 检查与有界投影优化；分别报告可行性、收敛和 violations |
| `runner.RegisterRiskPortfolioBuilder` | 注册风险分配 builder，冻结配置及 hash；预拟合矩阵须提供 SIDs/TrainingEnd/AvailableAt |
| `SummarizeLifecycles` / `SummarizeCapital` / `EstimateCapacityCost` / `Attribute` | 真实持仓/退出延迟、资本、成本与 benchmark/阶段归因；调用者提供可核验事件 |
| `FactorRegistry` / `OpenTrialLedger` / `CompareTrials` / `RandomBaselineScores` | 版本化元信息、JSONL trial、分离训练/样本外指标及可重复随机基线 |
| `NewResearchCache` | 字节预算 LRU，读写复制；identity 含 manifest/算法/schema/universe/revision/窗口 |

模型 builder 产生预测理想组合；lifecycle 的 retain/dropout 默认仍比较基础 score，使用预测排名须通过 PolicyContext 提供对应分数。风险 builder 无历史状态，换手限制由 policy 或 risk.OptimizeSpec.Previous 承担；不可行结果不能直接作为目标，也不承诺全局最优。第三方 ML/求解器需要注册扩展，不属于默认依赖。

报告不从目标接纳时间推断成交时长；聚合 lot 无法证明逐批归因时不能伪造 BatchID。普通 CLI 不自动采集完整逐批成交报告。trial 损坏/内容冲突会拒绝恢复且保留文件，多进程写入需外层 owner 串行管理；CompareTrials 不按样本外表现排序做模型选择。

更完整 Go 用法见仓库 `doc/factor_research_extensions.md`。真实成本、容量与模型有效性须独立样本外验证。

## replay 与 live

`runner.Run(ctx, c Config, sink Sink, out Output) (Result, error)` 是历史驱动（`RunMany` 批量运行共享计算的多个配置）；`runner.NewLive(ctx context.Context, c Config, sink Sink, clock func() int64, out Output) (*Live, error)` 使用调用者注入的时钟与已对账账户 sink，不创建行情定时器。`Observe(ctx, record)` 接收当前版本记录并同步推进处理；`Flush(ctx, decision)` / `FlushAt(ctx, decision, cutoff)` 由外部源驱动轮次完成。`Stop` 禁止新输入，`Join` 等待已接纳回调和计算后释放共享 Session。共享计算不合并目标、预算或研究状态。

文件路径：`Config.Files`（只能由宿主设置的数据目录根）限定 `Chunks[].Path` 与 `ArtifactPath`；`Run`/`RunMany` 对未设置根却带路径的配置直接报错，`runner.WriteRunArtifact(files, path, artifact)` 同样要求根。相对路径落在数据目录下，`..`、目录外的绝对路径和指向目录外的符号链接都会被拒绝（`internal/fsroot`）。`NewLive`、纸面/账户 sink、`NewOrmFin`/`NewStorageFin`/`LoadStorageMembership` 是嵌入式程序的装配 API，不属于[策略稳定导入集合](../guide/strat_custom.md#sdk_imports)。

嵌入式数据装配使用 `*runtime.Runtime` 的方法 `CompileFactorsLivePlan`、`SubscribeFactorsLive`、`InstallFactorsLive`、`BindFactorsLive`。CLI 默认通过 Hub：`execution.live_provider` 省略、`banexg` 或 `hub` 均走本机私有 socket；`runner.NewHubAccountSink` 使用 Hub 的账户应用接口，账户所有权不在机器人。

自定义生产嵌入才使用 `entry.RegisterFactorLiveBinding(name, factory)` 提供 transport、metadata、revision/funding 与账户证据；不能同机器人混用 Hub。实时 `env: dry_run` 只允许 Hub paper；`trade --dry-run` 是历史回放。live 拒绝全部 history 合成、source-event 决策及回放专用期权/终止结算能力。不提供完整真实 venue 的生产验收保证。运行与恢复见[共享账户指南](../guide/execution.md)。

## 数据与输出

VersionRecord 保存事件、可见性/接收时间、修订和有类型 Values。Snapshot getter 的复制是所有权边界，禁止以性能优化移除任意字段和 NULL。Session 与 Batch 的递归历史语义不同，不互相替代。

Manifest 记录代码、图、Universe、可见性、输入引用、标签和执行假设；它不同于原始记录。Result.Unresolved 保留未成熟标签。事件/posting Gob 是账户审计输出，时序 orders.gob 是订单报告，两者不互换。

## 结果字段与报告边界

`runner.Result` 在 `run.json` 的 `Results[]` 与 `run-completed` 中以 Go 字段名序列化。`Pairs` 仅在配对、滚动配对与篮子的回放收尾汇总；`PairResult` 提供 Y/X、Episodes、EpisodeCount、PnL、Trades、Wins、WinRate、InMarketBars、Bars、PausedBars、AvgHoldBars、LastBeta、Turnover、Unavailable 和 UnavailableLeg。Episodes 的预算为各对均分 400 条、每对至少 10 条，保留最早记录，可能不含完整历史。`PairEpisode` 含 StartMS、EndMS、Dir、EntryZ、ExitZ、Beta、Bars、Reason、PnL；Reason 为 exit/stop/maxhold/leg_missing/end。

逐对 PnL 按各对决策权重和价格计算，占初始 NAV 的比例，不分摊成本。`PairsGrossPnL` 为合计；`PairsResidual = PairsNAVReturn - PairsGrossPnL` 还含延迟价格、权重漂移和共享品种净额成交的差异。`PausedPeriods` 统计所有配对同期暂停的轮次，`IncompleteStreams` 列出输入不完整的数据流；`AllPairsUnavailable` 标识全无可交易配对，不能将其零交易净值解释为有效策略结果。

`Attribution` 仅 weights 账本生成，events/live 不输出。价格变动产生 LongPnL/ShortPnL；成本含 Fees、Slippage、Funding、PITCost，满足 `FinalNAV - InitialNAV = LongPnL + ShortPnL - Fees - Slippage - Funding - PITCost + Residual`。至多 20 个 TopSymbols 按绝对 Net 排序，Net 不含账户级资金费，所以所有品种 Net 的合计等于 NAV 变化加 Funding。运行出错提前返回时 Pairs/Attribution 可能缺失。

在策略的 `research` 下设 `panel: none` 只关闭输出 panel 行，不改变事件、内存 summary 或账本；默认 all。实际示例与排障见[结果指南](../guide/statarb.md#结果解读)。

## 稳定集合内的其余符号 {#stable-rest}

`factor/core`、`factor/stat`、`factor/strategies/statarb` 整包属于[稳定 import 集合](index.md#stable)，`factor/runner`、`factor/research`、`factor/portfolio` 只有清单列出的名称在其中。上文未提到的稳定名称按用途归类如下，签名用 `go doc github.com/banbox/banbot/factor/<包> <名称>` 查看。

| 归类 | 名称 |
| --- | --- |
| `factor/core` 图构造 | `New() *Builder`（`Add`、`Compile`）、`Compile(outputs map[string]*Node) (*Plan, error)`、`MomentumVolatility`、`NewSession(plan *Plan) (*Session, error)`；输入节点 `Field`、`Constant`、`RefAssetField`、`Fin`、`FinSourceField`、`Member`、`IndexMember`、`FlagMember`、`SectorCode`、`StaleFlag`、`Fresh`；自定义节点 `Custom(version, inputs, evaluate)` 与 `Linear(inputs, weights)` |
| `factor/core` 逐点与窗口 | `Add`、`Sub`、`Mul`、`Div`、`Pow`、`Min`、`Max`、`Abs`、`Neg`、`Log`、`Sqrt`、`Positive`、`Lag`、`EMA`、`StdDev`、`Highest`、`Lowest`、`DecayLinear`、`TsArgMax`、`TsArgMin`、`TsProduct`、`TsZScore`、`TR`、`ChaikinOsc`、`KAMABy`；多输出指标的单列形式 `AroonUp`、`AroonDown`、`AroonOsc`、`DonchianUpper`、`DonchianMid`、`DonchianLower`、`KeltnerUpper`、`KeltnerMid`、`KeltnerLower`、`PlusDI`、`MinusDI`、`VortexPlus`、`VortexMinus`、`IchimokuBase`、`IchimokuConversion`、`SupertrendDir` |
| `factor/core` 截面与分组 | `Rank`、`ZScore`、`Winsorize`、`Quantile`、`Residual`、`GroupDemean`、`GroupZScore`、`GroupDemeanByField`、`GroupZScoreByField`、`SectorDemeanBy`、`SectorZScoreBy`、`SectorRankBy`、`SectorPctRankBy`、`QuantileGroupZScore`、`QuantileGroupRank`、`QuantileGroupPctRank` |
| `factor/core` 数据与状态 | `Frame`、`Universe`、`Snapshot`、`SnapshotSpec`、`SnapshotStatus`、`Freeze`、`Requirement`、`InputSpec`、`ScopedInputSpec`、`FinInputSpec`、`StreamKey`、`Record`、`RoundBarrier`、`RoundKey`、`RoundToken`、`SideInputs`、`FinSource`、`FinSet`（`NewFinSet`）、`FinSweep`（`NewFinSweep`）、`MembershipSource`、`Numeric`、`Number`、`Node`、`NodeSpec`、`SubTFContext`、`Stage`；`Validity` 取 `Valid`、`Missing`、`Null`、`NotNumeric`、`NonFinite`、`Stale`、`Warmup`，`NodeKind` 取 `TS`、`CS`、`GROUP`，`StageKind` 取 `StageTS`、`StageCS`；错误 `ErrRoundStale`、`ErrRoundFrozen`、`ErrRoundExpired`、`ErrSnapshotIncomplete`、`SnapshotIncompleteError`；复制 `CloneFrame`、`CloneUniverse`、`CloneSnapshotSpec`；上限 `MaxExprWindow`、`MaxIndicatorPeriod`（均为 10000）、`MaxQuantileBuckets`（1000）；基本面元字段 `FinFieldPeriodEnd`、`FinFieldPubMS`、`FinFieldAgeMS`、`FinIsMeta`、`FinRefText` |
| `factor/core` 算子目录 | `Operators()`、`ExprNames()`、`ExprCatalog() []ExprHelp`、`LookupOp`、`LookupExpr`、`RegisterOp(def OpDef)`、`RegisterExprForm`、`OpDef`、`OpKind`（`OpPointwise`、`OpWindow`、`OpCrossSection`、`OpGroup`、`OpTechnical`）、`ParamDef`、`ParamKind`（`ParamPeriod`、`ParamPositive`、`ParamNonNegative`、`ParamUnitInterval`、`ParamAny`）、`ExprDef`、`ExprShape`、`ExprError`、`BatchFn`、`StepFn`、`ParseTimeFrameMS`、`SortedSIDs`、`ActiveFactorSIDs` |
| `factor/runner` 配置 | `Config` 由 `InputConfig`、`DecisionConfig`、`AccountConfig`、`OutputConfig` 内嵌组成（字段提升，可直接写 `c.Chunks`）；`Mode` 取 `Research`、`Weights`、`Events`、`Trade`；`PriceStream{Source, TimeFrame, Field}`、`ComputationContext`、`NewComputationGroup()`、`RunObservers`、`Builtins`；校验 `ValidateStaticConfig`、`ValidateReplayConfig`、`ValidateLiveConfig`，以及 `ResolveDecisionPortfolio`、`PreparePortfolioConfig` |
| `factor/runner` 定义元信息与扫描 | `DescribeDefinition(name string) (DefinitionMetadata, bool)`、`DefinitionCatalog() (builders, portfolios []string)`、`DefinitionInput`、`DefinitionParameter`、`DeclaredSchema`、`ScanParameters`（`ParamPoint`、`ParamPointResult`）、`PortfolioTrial`、`PortfolioTrialResult`、`NewPortfolioPolicy`、`RegisterPortfolioBuilderIdentity`、`ModelBuilderConfig`、`RiskBuilderConfig` |
| `factor/runner` 输出 | `Output`、`JSONOutput`、`NavOutput`、`TargetAcceptedOutput`、`Sink`、`RunArtifact`、`RunArtifactOutput`、`SymbolContribution`、`IncompleteStream`、`UniverseDropItem`、`DashboardPair`、`DashboardStrategyPairs`、`FiniteOrNil` |
| `factor/runner` 脚本钩子 | `ScriptRef`、`ScriptHookOptions`、`ScriptHookAudit`、`ScriptHookEvent`、`ScriptHookStats`、`ScriptCall`、`ScriptCaller`、`CallPure`、`RegisterScriptPortfolio`、`ScriptPortfolioName`、`ScriptHookIdentity`、`NewScriptAudit`、`MarkScriptParamsUsed`、`ScriptSlotPortfolio`、`ScriptSlotEntryFilter`、`ScriptOnErrorAllow`、`ScriptOnErrorDeny` |
| `factor/portfolio` | `PortfolioSpec{StrategyID, AccountID, DecisionTime, ExecutableAt, ExpireAt, PlanSequence, SnapshotID, PlanHash, FactorPlanHash, UniverseVersion, Budget, Mode, Diagnostics}`、`FrozenBudget{Version, Currency, NAV}`（策略 NAV，不是账户权益、保证金或杠杆）、`PortfolioMode`（`Full`、`Patch`）、`Diagnostic{Code, Detail}`、`TargetPortfolio`（`Targets()`、`Notional(sid)`、`Spec()`、`ID()`，getter 返回副本） |
| `factor/stat` 价差与交易带 | `RollingSpread`、`SpreadPoint`、`SpreadEstimator`（`NewSpreadEstimator(cfg SpreadModelConfig)`、`SpreadEstimate`）、模型名 `SpreadModelLogOLS`、`SpreadModelRawOLS`、`SpreadModelTLS`、`SpreadModelRatio`、`SpreadModelReturnDiff`、`SpreadModelKalman`、`SpreadModelCopula`、`KalmanPair`、`KalmanObservation`、`RollingReturnCorr`（`NewRollingReturnCorr`）、`BandTrader`、`BandConfig`（`BandModeReversion`、`BandModeMomentum`） |
| `factor/stat` 检验与估计 | `AugmentedDickeyFuller`（`ADFSpec`、`ADFResult`）、`EngleGranger`、`Johansen`（`JohansenSpec`、`JohansenResult`、`JohansenTraceCriticalValues`、`JohansenMaxEigCriticalValues`）、`Regress`（`Regression`）、`FitOU`（`OU`）、`FitPCA`（`PCAModel`）、`HurstExponent`、`KendallTau`、`MeanStd`、`NormCDF`、`NormInv`、`WilderRSI`、`FactorNeutralWeights`（`NeutralAllocation`） |
| `factor/stat` copula 与抽样 | `CopulaFamily`（`CopulaGaussian`、`CopulaClayton`、`CopulaGumbel`、`CopulaFrank`、`CopulaEmpirical`、`CopulaAuto`，`ValidateCopulaFamily`）、`CopulaConfig`、`CopulaPoint`、`RollingCopula`（`NewRollingCopula`）、`CopulaTrader`（`NewCopulaTrader`）、`CopulaConditionalCDF`、`EmpiricalCopulaConditionalCDF`、`CopulaLogDensity`、`CopulaParameterFromTau`、`CopulaProbitScore`、`FrankThetaFromTau`、`FrankDebye1`、`RankUniforms`；`EventSpan`、`EventUniqueness`、`SequentialBootstrap`、`ValidateSpans`；`RandomForest`（`RandomForestConfig`、`DefaultRandomForestConfig`、`TrainRandomForest`、`TrainSequentialBootstrapForest`、`RestoreRandomForest`） |
| `factor/strategies/statarb` | 规格 `PairsSpec`、`RollingPairsSpec`、`BasketsSpec`、`BasketDef`、`ResidualStatArbSpec`、`Pair`；脚本入口 `RegisterScriptPairs`、`RegisterScriptRollingPairs`、`NewScriptEntryFilter`、`PairFilterContext` |
