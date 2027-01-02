# banbot 统计套利：配对策略、数值 API 与研究运行合同

前提已掌握时序策略文档（DataSeries/Kline、公共类型、通用配置）与截面因子文档（runner、YAML 通用字段、Frame、portfolio、Full/Patch、`Params`、`RegisterDefinition`/`RegisterPortfolioFactory`、实盘通用约束、价格流与过期默认值）；本文只写统计套利专属内容。

## 0. 总览与术语

唯一链路：**可见数据 → 训练（离线、冻结）→ 当期信号 → 目标组合 → 成交与账户证据**。

| 环节 | 产物 |
| --- | --- |
| 训练（调用方 Go 代码，只读训练区间） | β/α、残差尺度、阈值、持有期、候选参数 |
| 冻结（写 YAML `params`，进 manifest hash；或 ParameterArtifact/ModelArtifact） | 不可变参数 |
| 信号（runner 每决策轮在线算） | 每对 z-score、带状态仓位 ±1/0 |
| 目标（`RegisterPairs` / `RegisterRollingPairs` / `RegisterBaskets` / `RegisterResidualStatArb` builder 输出不可变 `fportfolio.TargetPortfolio`：`ID()` 内容哈希，`Targets()` 返回 SID→NAV 比例副本） | 目标权重、诊断码 |
| 证据（Weights/Events 账本及其输出文件） | 成交、费用、资金费 |

术语：`Y` 被解释腿（做多价差时买入）；`X` 解释腿（做多价差时卖出）；`z` = 价差残差/残差标准差；`β` 对数回归斜率（弹性）；决策 bar = `run_timeframes` 对应已收盘 K 线。统计函数不读时钟、账户、交易所；数据经 `DataSeries.Values` 传入，保留类型与 NULL，缺失须显式排除，不得当 0。

## 1. 防未来函数与可见性规则

1. 选对、选方向、拟合 β/α/残差尺度/阈值/持有期/参数候选：只用 `EndAt <= TrainEnd` 且 `AvailableAt <= 冻结时刻` 的观测。`factor/stat`、`lab/chan` 数值函数不做时间过滤，由调用方裁剪。
2. **配对池选择属于训练**：全样本挑出的“协整对”回测是选择偏差。
3. `research.SelectParameters` 只保留 `BeginAt >= TrainStart`、`EndAt <= TrainEnd`、`AvailableAt <= spec.AvailableAt` 的观测，仅对保留行校验 `SID>0`、`Candidate` 非空、`EndAt > BeginAt`、`AvailableAt >= EndAt`、`NetReturn` 有限。`research.ResolveParameters(artifacts, asof, manifestID)` 只接受 `ManifestID` 匹配、`AvailableAt <= asof`、`TrainEnd < asof`、ID 为内容哈希的产物，取 AvailableAt 最新者（并列取 ID 更大者）；无可见产物或损坏均报错。
4. 在线 `RollingSpread` 只用当前及过去已收盘 bar；窗口拟合包含当前 bar（决策时点已收盘），不含未来 bar。
5. 执行只用决策后、`LatencyMS` 之后且严格晚于决策时间的价格；Events 需 tick 或 1m 流（K 线 OHLC 不能重建盘中路径）；`DecisionDelayMS` 推迟可见截止。
6. `KalmanPair.Observe` 的 `Error`/`Variance` 是**更新前**预测新息，可直接作当期标准化残差；`FitKalmanNoise` 的 Q/R 只能由训练样本拟合并冻结。
7. 静态 SQL 最新值表只能声明 `data.pit_policy: static-approximation`；严格 PIT 需不可变 archive 或带证据的版本页 provider。
8. 测试窗口结果不得用于选参；`asof` 只保证可见性，不防人工回看后改参，此类改动计入试验次数。
9. 协整检验统计量须与匹配确定性项的临界值比较（3.1），不能用普通 ADF/正态表。
10. 数值合法（有限、可识别、收敛）≠ 显著或可盈利。

## 2. 配对策略：`fstatarb.RegisterPairs`

### 2.1 签名与类型

```go
func RegisterPairs(rg *runner.Registry, name string, build func(*runner.Params) (PairsSpec, error)) error
type Pair struct{ Y, X string }          // 与运行 SIDMap 中符号完全一致，如 "ETH/USDT:USDT" 或现货 "BTC/USDT"
type PairFilterContext struct {
    DecisionTime      int64
    Pair              Pair
    ProposedSide      int                // +1（做多 Y / 做空 X）或 -1（做空 Y / 做多 X）
    Z, Beta, HalfLife float64            // 当期价差 z（或 copula 分位分）、名义 β、FitOU 半衰期（不可用为 NaN）
    RollingCorr       float64            // CorrWindow 内 1-bar 对数收益相关系数（不可用为 NaN）
    Hurst, SpreadRSI  float64            // 当前窗口价差 Hurst ∈ [0,1] 与 Wilder RSI ∈ [0,100]（不可用为 NaN）
    CopulaProbYGivenX float64            // SpreadModel=="copula" 时 P(U<=u | V=v)，否则 NaN
    CopulaProbXGivenY float64            // SpreadModel=="copula" 时 P(V<=v | U=u)，否则 NaN
    FeaturesY         map[string]float64 // Y 腿当期有效特征值（辅助读取 ctx.FeatureY(name)）
    FeaturesX         map[string]float64 // X 腿当期有效特征值（辅助读取 ctx.FeatureX(name)）
}
type PairsSpec struct {
    Pairs             []Pair
    Field             string                                      // kline 字段，缺省 "close"
    Window            int                                         // 回归/Copula/预热窗口（决策 bar 数），>= 3
    Band              stat.BandConfig                       // 见 2.3（SpreadModel=="copula" 时 Entry/Exit 可留 0）
    Gross             float64                                     // 单对基础总名义占策略 NAV；0 = 1/len(Pairs)
    LongOnlySpot      bool                                        // 禁止开出会做空现货腿（SpotSIDs / Valuation=="spot"）的价差仓位
    MinBeta           float64                                     // 入场最小名义 β 下限（>=0），见 2.4
    AllowNegativeBeta bool                                        // 默认 false（要求入场名义 β > max(0, MinBeta)）
    DynamicExitZ      bool                                        // 默认 false（线性回归模型持仓期用冻结斜率计算退出/止损 z）
    DriftBand         float64                                     // 持仓期免调仓 L1 权重漂移缓冲带（>=0，0 关闭）
    WeightMode        string                                      // ""/"equal"（默认固定 Gross）或 "inverse_vol"（按 1/ScaleStd 风险平价）
    MaxPairGross      float64                                     // inverse_vol 下单对敞口上限 [0,1]；0 默认 min(TotalGross, 2*Gross)
    SpreadModel       string                                      // ""/"log_ols"（默认）、"raw_ols"、"tls"、"kalman"、"ratio"、"return_diff"、"copula"
    Copula            stat.CopulaConfig                     // SpreadModel=="copula" 的族与条件概率阈值（见 3.2）
    KalmanDelta       float64                                     // SpreadModel=="kalman" 状态转移噪声比例 (0,1)，0 缺省 1e-4
    KalmanVe          float64                                     // SpreadModel=="kalman" 观测噪声方差 (>0)，0 缺省 1e-3
    DynamicHedge      bool                                        // 默认 false（入场冻结 β）；true 时持仓对冲比随当期在线估计动态更新
    MinHalfLife       float64                                     // 可选在线入场 FitOU DiscreteHalfLife 下限（>=0，bar 数）
    MaxHalfLife       float64                                     // 可选在线入场 FitOU DiscreteHalfLife 上限（>=0，0 关闭）
    MinRollingCorr    float64                                     // 可选在线入场 1-bar 对数收益相关下限 [0,1]（0 关闭）
    CorrWindow        int                                         // 相关性窗口（bar 数，>=4）；MinRollingCorr>0 且为 0 时默认 Window
    MinHurst          float64                                     // 可选在线入场价差窗口 Hurst 下限 [0,1]（启用时 Window>=8）
    MaxHurst          float64                                     // 可选在线入场价差窗口 Hurst 上限 [0,1]（如均值回归设 0.5）
    SpreadRSIPeriod   int                                         // 可选价差窗口 Wilder RSI 周期（>=2，Window >= Period+1）
    SpreadRSIUpper    float64                                     // 做空价差（reversion）RSI 下限 (0,100)，仅设周期时默认 70
    SpreadRSILower    float64                                     // 做多价差（reversion）RSI 上限 (0,100)，仅设周期时默认 30
    ExtraFeatures     func(FactorContext) map[string]*fcore.Node // 可选逐腿自定义 factor DAG 特征列
    FeatureExprs      map[string]string                           // 可选逐腿表达式特征列（绑定别名 kline）
    EntryFilter       func(PairFilterContext) bool                // 可选无前视可编程入场过滤钩子（仅拦截新开仓，绝不阻塞平仓）
}
```

`Params`（`Float/Int/Bool/Err/Unused`）见截面因子文档；相关行为：`Int` 小数报错不截断；`Bool` 仅 0/1；`Unused()` 忽略 `window`、`k`，**不会自动执行**，须在 build 中自行检查并返回错误，否则拼错的参数名静默回退默认值。**无字符串读取方法**，`Pairs`、`Field` 不能由 YAML 参数化，不同品种组合须注册不同名字。

`build` 同一次运行被多次调用（定义编译、预检、工厂创建），须为纯函数，无 IO/全局副作用。

注册占用定义名 `name` 与工厂名 `name-pairs-v1`（均不能已注册；先注册定义名，工厂失败时定义名已被占用）。构造器自动绑定，YAML 只需 `name`；显式 `portfolio.builder` 优先。

### 2.2 校验（build 返回后）

`build`/`name` 为空→注册失败；`Params.Err()` 非空→返回该错误；`Field==""`→`"close"`；`len(Pairs)==0`、`Window<3`（启用半衰期门控需 `Window>=4`、Hurst 门控需 `Window>=8`、`SpreadRSIPeriod>0` 需 `Window>=SpreadRSIPeriod+1`）、`Band.Validate()` 失败（`SpreadModel=="copula"` 时 `Band.Entry/Exit` 可留 0 自动按 `Copula` 概率映射）→错误；`Gross==0`→`1/len(Pairs)`；`Gross<=0` 或 `Gross*len(Pairs) > 1+1e-9`→错误（总敞口不得超 NAV）；`MinBeta<0`、`DriftBand<0`、`MinHalfLife<0`、`MaxHalfLife<0`（或 `0<MaxHalfLife<MinHalfLife`）或非有限→错误；`MinRollingCorr` 不在 `[0,1]` 或 `CorrWindow` 非法（`MinRollingCorr>0` 或 `CorrWindow>0` 时需 `>=4`）→错误；`MinHurst/MaxHurst` 不在 `[0,1]` 或 `0<MaxHurst<MinHurst`→错误；`SpreadRSIPeriod==1` 或 `<0`、`SpreadRSIUpper/Lower` 不在 `[0,100)` 或 `Lower>=Upper`→错误；`SpreadModel` 非 `""`/`"log_ols"`/`"raw_ols"`/`"tls"`/`"kalman"`/`"ratio"`/`"return_diff"`/`"copula"` 或 `Copula.Normalize()` 失败→错误；`KalmanDelta` 不在 `(0,1)`（0 缺省 `1e-4`）或 `KalmanVe<=0`（0 缺省 `1e-3`）→错误；`WeightMode` 非 `""`/`"equal"`/`"inverse_vol"`→错误；`MaxPairGross` 不在 `[0,1]` 或非有限→错误；`ExtraFeatures`/`FeatureExprs` 空名、nil 节点或重名→编译失败；`Y==""`/`X==""`/`Y==X`→错误；Y/X 不在运行 `SIDMap`（且不在 `UnavailableSymbols`）→构造组合构造器时报错（`PreparePortfolioConfig`，资源装配前）。

构造期不检查可交易性（见 2.4）。

### 2.3 带状态信号机：`stat.BandConfig` / `BandTrader`

```go
type BandConfig struct {
    Entry, Exit, Stop float64
    MaxHold           int    // 决策轮数，0 关闭
    LongOnly          bool   // 禁止做空价差 (-1)
    ShortOnly         bool   // 禁止做多价差 (+1)
    Mode              string // ""/"reversion"（默认均值回归）或 "momentum"（顺势突破跟随）
}
func (c BandConfig) Validate() error
func (c BandConfig) CloseReason(prevPos int, z float64) string
func NewBandTrader(cfg BandConfig) (*BandTrader, error)   // 每个价差一个实例
func (b *BandTrader) Step(z float64) int                  // -1/0/+1
func (b *BandTrader) Position() int
```

校验：`Mode` 为 `""`/`"reversion"`/`"momentum"`；阈值有限；`Entry>0`；`0<=Exit<Entry`；`"reversion"` 下 `Stop==0 或 Stop>Entry`，`"momentum"` 下 `Stop==0 或 Stop>Exit`；`MaxHold>=0`；LongOnly 与 ShortOnly 互斥。**无内置阈值默认值**（`p.Float("entry", 2)` 的 2 是调用方选择）。

状态转移：
1. 每次 `Step` 先：`blocked` 且 `|z|<=Exit` → 清除。
2. 非有限 z：返回当前仓位，状态不变。
3. `"reversion"`（默认均值回归）：
   - 持仓：`held++`，按优先级：`Stop>0 且 |z|>=Stop` → 平仓并置 `blocked`；`|z|<=Exit`（均值回归且 `Exit==0` 时为 z 过零）→ 平仓（不置 blocked）；`MaxHold>0 且 held>=MaxHold` → 平仓并置 `blocked`。
   - 空仓：`blocked` 或 `|z|>=Stop`（Stop>0）→ 保持 0；否则 `z<=-Entry` → +1（做多价差），`z>=Entry` → -1（做空价差），受 LongOnly/ShortOnly 限制。
4. `"momentum"`（相对强弱顺势突破）：
   - 持仓：`held++`，按优先级：`Stop>0` 且反向跌破（`pos>0 && z<=-Stop` 或 `pos<0 && z>=Stop`）→ 平仓并置 `blocked`（`stop`）；回落至均线带（`pos>0 && z<=Exit` 或 `pos<0 && z>=-Exit`）→ 止盈平仓（`exit`，不置 blocked）；`MaxHold>0 且 held>=MaxHold` → 平仓并置 `blocked`（`maxhold`）。
   - 空仓：`blocked` → 保持 0；否则 `z>=Entry` → +1（顺势做多价差），`z<=-Entry` → -1（顺势做空价差），受 LongOnly/ShortOnly 限制；持仓不会单步翻向。

`blocked`：止损/到期平仓后，z 回到 `[-Exit,Exit]` 才允许再入场。

### 2.4 运行时语义（每个决策轮）

每对持有私有 `SpreadEstimator`（7 类 `SpreadModel`）、`BandTrader`（或 `CopulaTrader`）、滚动收益相关跟踪器、冻结名义 β 与模型斜率、最近无量纲 `ScaleStd`、仓位与上一轮持仓基准。

**支持的 `SpreadModel`**：
- `""` / `"log_ols"`（默认）：对数价格 `ln(Y) = α + β·ln(X)` 滚动窗口 OLS，名义对冲比 `NotionalBeta = β`。
- `"raw_ols"`：原始价格 `Y = α + β_raw·X` 滚动窗口 OLS，1 股 Y 对冲 `-β_raw` 股 X，自动换算为美元名义对冲比 `NotionalBeta = β_raw · (priceX / priceY)`，`ScaleStd = Std / priceY`。
- `"tls"`：对数价格二维正交回归（Deming / Total Least Squares），满足交换 Y/X 的倒数对称性 `β_YX · β_XY = 1` 与 `Z_YX = -Z_XY`。
- `"kalman"`：状态空间随机游走配对（复用 `stat.KalmanPair`，`ProcessVariance = KalmanDelta/(1-KalmanDelta)`，`ObservationVariance = KalmanVe`），预热满 `Window` 步后以更新前一步预测新息 `Z = Error / sqrt(Variance)` 作为无前视在线 Z-Score；支持 `DynamicHedge: true` 随在线斜率连续更新持仓对冲比。
- `"ratio"`：价格比值 `R = Y/X` 滚动布林带 `Z = (R - mean)/std`，固定等额美元中性 `NotionalBeta = 1.0`（`wY = +0.5·pos·G, wX = -0.5·pos·G`）。
- `"return_diff"`：滚动窗口累计收益率差 `(Y/Y_0) - (X/X_0)` 的 Z-Score，固定等额美元中性 `NotionalBeta = 1.0`。
- `"copula"`：滑动 `Window` 内无前视中位秩变换 `u_t = (less + 0.5·eq)/N ∈ (0,1)`（`u` 为 Y、`v` 为 X），支持 `Copula.Family` 为 `""`/`"auto"`（默认按最大对数似然/AIC 自动选族，`τ<=0` 回退 `gaussian`/`frank`）、`"empirical"`、`"gaussian"`、`"clayton"`、`"gumbel"`、`"frank"`；对冲比取同窗口对数 OLS 斜率 `NotionalBeta = β`。均值回归入场要求双向条件概率同时触发：`P(U<=u|V=v) <= LowerProb`（默认 `0.05`）且 `P(V<=v|U=u) >= 1-LowerProb` 开多价差 `+1`，`P(U<=u|V=v) >= UpperProb`（默认 `0.95`）且 `P(V<=v|U=u) <= 1-UpperProb` 开空价差 `-1`；当双向条件概率回到或穿越 `[0.5-ExitBand, 0.5+ExitBand]`（`ExitBand` 默认 `0`）时平仓。

每轮：

| 步骤 | 条件 | 行为 | 诊断码 |
| --- | --- | --- | --- |
| a | Y/X 的 `pairs-log-v1` 值缺失或非 Valid（含价格<=0） | 暂停该对并重置相关性前值锚点；已有仓位立即平仓并重置状态机（`leg_missing`） | `pair-input-missing` / `pair-closed-missing-leg` |
| b | `SpreadEstimator.ObserveLog` 未就绪（窗口/预热未满、零方差、非有限） | 跳过；不推进状态机 | `pair-warmup` |
| c | 就绪，某腿不可交易，当前仓位 0 | 不开仓，不推进状态机 | 无 |
| c2 | 就绪，当前仓位 0，状态机预览拟开仓（`proposed = ±1`）但未通过任一入场门控（名义 β、`MinRollingCorr`、`MinHalfLife/MaxHalfLife`、`MinHurst/MaxHurst`、`SpreadRSI` 或 `EntryFilter`） | 拦截本次入场，保持空仓且不改变状态机（未触发入场信号时仍正常推进状态机以解除 `blocked`） | 无 |
| d | 就绪，当前有仓位 | **不受任何入场门控阻拦**：默认用 `EvalFrozenZ`（或 `CopulaTrader` 当期双向条件概率）推进状态机，按规则止盈/止损/到期平仓 | 无 |
| e | `Step` 后开仓（或持仓且 `DynamicHedge: true` 并通过 β 守卫） | 记录/更新名义 `β = est.NotionalBeta` | 无 |
| f | 所有对都未就绪（且无因缺失平仓的对） | 返回 nil 目标 + `pairs-not-ready` | `pairs-not-ready` |
| g | 其他 | 按 `WeightMode` 与 `DriftBand` 为每个仓位≠0 的对计算目标权重输出；非空诊断附到目标 | 本轮诊断 |

权重（`pos∈{-1,0,+1}`，`G`=该对分配名义，`β` 冻结值，`N=1+|β|`）：理论权重 `idealW_Y = pos·G/N`，`idealW_X = -pos·G·β/N`。
- **跨配对分配（`WeightMode`）**：`""`/`"equal"` 时每对固定 `G = Gross`；`"inverse_vol"` 时将 `TotalGross = Gross × 可用配对数` 按当前持仓配对 `1/point.Std` 归一化分配，并用注水法限制单对 `G <= MaxPairGross`（未设时默认 `min(TotalGross, 2*Gross)`），总敞口始终 `<= 1`。
- **持仓漂移缓冲（`DriftBand > 0`）**：若本轮 `pos == prevPos != 0` 且上一轮持仓按当期价格与 `Budget.NAV` 自然漂移后的权重 `(preWY, preWX)` 满足 `|idealW_Y - preWY| + |idealW_X - preWX| < DriftBand`，则保持 `(preWY, preWX)` 避免频繁微调再平衡（若总敞口因漂移超 `1` 则超额缓冲对回退至理论权重）；`pairStats.Turnover` 以 `(preWY, preWX)` 为基准，缓冲轮次记 0 主动换手。
- 同一 SID 出现在多对时**叠加**，净额可对消，零权重删除。`pos=+1` 买 Y 卖 X；X 名义 = |β|×Y 名义（对数模型弹性对冲）。

- **期现套利（Spot + Linear 混合池）**：根配置在 `markets` 下分别声明现货（`type: spot`）与线性永续（`type: linear, kind: perp`）两个市场后，`pairs` 可同时包含现货 `BTC/USDT` 与永续 `BTC/USDT:USDT`（同名歧义时写 `市场标签@品种`）。账本禁止裸做空现货（负目标权重/数量直接报错），且 `funding_policy: storage` / `required-stream` / `funding_apr` 下仅永续腿结算资金费、现货腿资金费恒为 0。若 `Pair{Y: "BTC/USDT:USDT", X: "BTC/USDT"}`（β>0），做空价差（`pos=-1`）即做空永续 Y + 做多现货 X，可配 `BandConfig{ShortOnly: true}` 或 `PairsSpec{LongOnlySpot: true}`（诊断 `pair-spot-short-blocked`）避免反向做空现货腿。
- **入场正 β 守卫**：默认拒绝 `Beta <= 0` 入场（避免两腿同向失去对冲），需允许负斜率时显式设 `AllowNegativeBeta: true`。
- **退出信号与冻结对冲比一致**：默认（`!DynamicExitZ`）持仓期退出/止损 z 基于入场冻结 β 在当前窗口上的残差均值与标准差（`EvalWithBeta`，`ddof=1`），避免滚动 β 漂移造成虚假回归平仓；设 `DynamicExitZ: true` 则使用每轮重拟合 OLS 的 `point.Z`。
- **窗口**=最近 N 个**可用观测**，非日历 bar；某腿无效的 bar 不进窗口，覆盖时间会拉长。
- **Full/Patch**：目标为 NAV 比例；Full 下未入目标的 SID 视为 0。平仓对被从目标删除，故**不得设 `portfolio.mode: patch`**（Patch 只改目标内 SID，未列出的仓位永不平仓）；缺省 full。
- **nil 目标 vs 空目标**：nil（f）= 本轮无新目标；引擎不替换待执行目标，Weights 账本数量不变（沿用此前持仓），`Result.Skipped++`，评估权重不更新；已提交未成交目标仍按窗口执行或过期。非 nil 空 map（所有对平仓）= Full 下全部清零，无需报价即可执行。预热期（窗口未满）为 nil，就绪后无仓位即为空目标。
- 单腿整根 kline 缺失时：Weights 回测由按对 PIT 处理（见下条，该腿被剔、该对平仓并暂停）；无 PIT 的路径（Events/Trade、`pit_min_universe_ratio` 之外的拒绝场景）该轮无决策回调（`pair-input-missing` 对应值无效/价格<=0）。
- Weights 回测的 PIT 按配对判定：某腿在决策网格缺数据（退市、未上市、缺口）时，该腿被剔出宇宙，含该腿的配对平仓并暂停（诊断 `pair-closed-missing-leg`），其余配对继续交易；两腿恢复后可重新开仓。五池相同的静态池同样适用；所有配对同期暂停的周期计入 `Result.PausedPeriods`，不计 `Incomplete`。`pit_delist_penalty_bps` 为被平仓腿的退市惩罚（0=默认 100，<0 关）。

### 2.5 YAML

只写 `name` 与参数；根配置（`data.pit_policy`、`execution.funding_policy`、`execution.mode`、`prices` 等）按通用文档。

```yaml
pairs: ['ETH/USDT:USDT', 'BTC/USDT:USDT']
run_policy:
  - name: eth-btc
    id: pair1
    engine: factor
    run_timeframes: [1h]
    params: {window: 120, entry: 2, exit: 0.5, stop: 4, maxHold: 0, gross: 0}
```

- `params` 键即 build 读取键；未知键仅在 build 调用 `Unused()` 时报错；改任一参数即新策略身份（manifest hash）。
- 加载器把 `params.window` 写入 `Factor.Window`、`params.k` 写入 `portfolio.K`（配对不用）；配对窗口由 `PairsSpec.Window` 决定，宜与 `window` 一致。`swapPerBars`/`holdBars` 在因子策略中被加载器拒绝（`maxHold` 可用）。
- `research` 命令对配对只输出 `logp` 面板与标签诊断；绩效来自 `backtest --mode weights|events`。Weights 回测的 `Result.Pairs` 给出每对独立结果（Episodes：入/出场时间、Dir、EntryZ/ExitZ、冻结 Beta、Bars、Reason=exit|stop|maxhold|leg_missing|end、PnL；汇总 PnL、Trades、WinRate、InMarketBars、PausedBars、AvgHoldBars、LastBeta、Turnover，Episode 总量上限 400 条在各对间均分（每对至少 10 条），超出看 EpisodeCount）。逐对 PnL 为按各对自身目标权重和决策时刻价格的近似归因（不含成本，成本以 Turnover 为代理）；对账看 `PairsGrossPnL`、`PairsNAVReturn`、`PairsResidual`（残差≈成本+执行近似）。`Result.Attribution` 另给多/空腿盈亏、敞口、成本与 `TopSymbols`（单一品种贡献占比）。

### 2.6 价格流、成交时点与成本（Weights）

**默认价格流**：Weights 且未写 `prices` 且无表达式时 = 决策周期 K 线 close（Events 存储回放默认 `kline 1m close`；归档有 tick 流时默认 `{tick,event,price}`）。

**可观察时点**：目标须在报价 `AtMS > DecisionTime`、`AtMS >= DecisionTime+latency_ms`、`AvailableAt <= now` 且在 `expiry_ms`（默认 60000）内的价格执行。故 **1h 决策 + 默认 1h close 价格流 + 默认 expiry**：下一根报价在 1h 后，非空目标全部过期，零成交（实测：账本无持仓、费用 0）。解决：配 `prices: {source: tick, timeframe: event, field: price}` 或 `kline/1m/close`（实测 tick 流在决策后 1ms 成交）。仅提高 `expiry_ms` 让其在下一根 K 线成交未实测，且成交价为下一根收盘。

**Weights 账本对漂移计费**：账本每次执行目标都按 `qty = w × spec.Budget.NAV / price` 重算数量（NAV=决策时账本 NAV，随盈亏复利），与现有数量之差按 `fee_rate`+`slippage_rate` 计费。`DriftBand == 0` 时配对每个决策轮都输出恒定目标权重，**持仓期间价格漂移每轮被再平衡回目标权重并计费**；设置 `DriftBand > 0` 可在偏离未超阈值时输出自然漂移权重以省去无谓摩擦成本。Gross 是当前 NAV 比例而非初始 NAV。`research.Evaluate` 的 `Costs = CostRate × Σ|w−w_prev|` 只计权重差、不含漂移，与账本口径不同（`Result.Book` 为账本口径）。Events 路径是否同样产生漂移再平衡成交未实测。

### 2.7 自定义路径（外部静态 β）

两腿在线模型见 `RegisterPairs` / `RegisterRollingPairs`（`SpreadModel`），3 腿及以上协整篮子直接用 `RegisterBaskets`（2.9），截面 PCA / 基准残差 OU `s-score` 直接用 `RegisterResidualStatArb`（2.10）；仅当需要注入自定义状态机或外部离线静态模型时才需底层通用接口：
1. `runner.RegisterDefinition(name, func(c runner.Config) (*fcore.Plan, research.ComboSpec, error))`：`fcore.New().Add(name, node).Compile()` 编译对数价格节点（`fcore.Field("kline", field, c.Factor.TimeFrame)` + `fcore.Custom(version, inputs, fn)`，同 `pairs-log-v1` 形式），组合为 `research.ComboSpec{Method: research.Equal, Columns: [...]}`。
2. `runner.RegisterPortfolioFactory(name, func(c runner.Config) (runner.PortfolioBuilder, error), validator)`：名字须含 `-v`；validator 只做纯参数检查，不构造状态。
3. 构造器：`func(frame fcore.Frame, universe fcore.Universe, spec fportfolio.PortfolioSpec, def research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error)`；输出 `fportfolio.NewTargetPortfolio(spec, weights)`，`spec` 用入参。
4. YAML：`portfolio: {builder: <name>-v1}`（显式值优先）。

**脚本版 `EntryFilter`（slot=`entry_filter`）**：`fstatarb.RegisterScriptPairs(runner.Default(), base, ref, opts, build)` / `RegisterScriptRollingPairs(...)` 以 `<base>-js-<identity12>` 注册同一 `build`，并把脚本 `allow(ctx)->bool` 作为 `EntryFilter`（若 `build` 已设原生 `EntryFilter`，先原生后脚本，二者 AND）；YAML `definition` 填返回的名字。脚本版本/`Params`/`OnError` 变化即新名字（新哈希，旧持仓按旧名恢复）；`meta.params` 的键视为已读，不触发拼写告警。只在平仓态拟开仓时调用，平仓/止损不受影响。纯函数：无任何能力，时钟=`DecisionTime`，种子由身份+决策时间+配对推导。`ctx` 字段：`decisionTime/y/x/proposedSide/z/beta/halfLife/rollingCorr/hurst/spreadRSI/copulaProbYGivenX/copulaProbXGivenY/featuresY/featuresX`，NaN/Inf 导出为 `null`。脚本报错、超时、panic、产生副作用或返回非布尔时，默认拒绝本次开仓（`OnError: "deny"`，`"allow"` 需显式配置），并写入 `audit.Snapshot()` 的事件（最近 64 条，含决策时间/配对/原因/处理）。不提供脚本退场与脚本标量因子。

有状态构造器每决策轮只能调用一次（重复会重复推进滤波状态），状态须每次运行私有。

### 2.8 滚动重选配对策略：`fstatarb.RegisterRollingPairs`

无需在 Go 代码硬编码交易对字面量，直接以运行宇宙（YAML `pairs`）为候选池，按“形成期 + 交易期”周期性无前视重选配对。占用定义名 `<name>` 与组合工厂名 `<name>-rolling-pairs-v1`。

```go
func RegisterRollingPairs(rg *runner.Registry, name string, build func(*runner.Params) (RollingPairsSpec, error)) error
type RollingPairsSpec struct {
    Candidates        []string              // 可选候选子集；为空时默认使用 Universe.Investable 全部品种
    Field             string                // kline 字段，缺省 "close"
    FormationBars     int                   // 形成期窗口（决策 bar 数），>= 20
    ReselectBars      int                   // 重选间隔/交易期长度（决策 bar 数），>= 1
    PairCount         int                   // 每期最多入选配对数，缺省 5（>0）
    MaxPerSymbol      int                   // 同一品种当期入选配对最多出现次数，缺省 2（>0）
    SelectionMethod   string                // ""/"cointegration"（默认）或 "distance"（Gatev 最小距离法）
    MinCoverage       float64               // 形成期双腿同时有效比例下限，缺省 0.9，范围 (0,1]
    MinCorr           float64               // 形成期对数收益 Pearson 相关下限 [0,1]；cointegration 缺省 0.5，distance 为 0 时要求 >0
    MaxADF            float64               // cointegration 残差 ADF t 统计量上限（<0），0 缺省 -2.86
    ADFLags           int                   // EngleGranger 残差 ADF 滞后阶数（>=0，且 FormationBars >= ADFLags+6）
    MinHalfLife       float64               // FitOU DiscreteHalfLife 下限（>=0，bar 数）
    MaxHalfLife       float64               // FitOU DiscreteHalfLife 上限；0 缺省 float64(FormationBars)
    Window            int                   // 在线 RollingSpread 窗口；0 缺省 FormationBars（>=3）
    Band              stat.BandConfig // 进出场与止损/最大持仓阈值（2.3）
    Gross             float64               // 单槽位名义敞口比例；0 缺省 1/PairCount，须 Gross*PairCount <= 1
    MinBeta           float64               // 形成期与在线入场 β 下限（>=0）
    AllowNegativeBeta bool                  // 默认 false（要求 β > max(0, MinBeta)）
    DynamicExitZ      bool                  // 默认 false（持仓退出用 EvalWithBeta 冻结 β）
    DriftBand         float64               // 持仓期免调仓漂移缓冲带（>=0）
    WeightMode         string                                      // ""/"equal" 或 "inverse_vol"
    MaxPairGross       float64                                     // inverse_vol 单对上限 [0,1]；0 缺省 min(TotalGross, 2*Gross)
    SpreadModel        string                                      // ""/"log_ols"（默认）、"raw_ols"、"tls"、"kalman"、"ratio"、"return_diff"、"copula"
    Copula             stat.CopulaConfig                     // SpreadModel=="copula" 配置
    KalmanDelta        float64                                     // SpreadModel=="kalman" 状态转移噪声比例 (0,1)，0 缺省 1e-4
    KalmanVe           float64                                     // SpreadModel=="kalman" 观测噪声方差 (>0)，0 缺省 1e-3
    DynamicHedge       bool                                        // true 时持仓期动态更新名义对冲比
    OnlineHalfLifeGate bool                                        // true 时交易期开仓前额外校验在线窗口 FitOU 半衰期落入 [MinHalfLife, MaxHalfLife]
    MinRollingCorr     float64                                     // 交易期在线入场 1-bar 对数收益相关下限 [0,1]
    CorrWindow         int                                         // 在线相关性窗口（>=4，0 缺省 Window）
    MinHurst, MaxHurst float64                                     // 交易期在线价差窗口 Hurst 门控 [0,1]
    SpreadRSIPeriod    int                                         // 交易期在线价差窗口 Wilder RSI 周期
    SpreadRSIUpper     float64                                     // 价差 RSI 上阈值（reversion 做空下限，缺省 70）
    SpreadRSILower     float64                                     // 价差 RSI 下阈值（reversion 做多上限，缺省 30）
    ExtraFeatures      func(FactorContext) map[string]*fcore.Node // 可选逐腿自定义 factor DAG 特征列
    FeatureExprs       map[string]string                           // 可选逐腿表达式特征列
    EntryFilter        func(PairFilterContext) bool                // 可选在线开仓过滤钩子
    HandoffMode        string                                      // ""/"graceful"（默认优雅退场）或 "immediate"（换期立即平仓）
}
```

- **严格 PIT 筛选与确定性**：第 `t` 根决策 bar 重选只读 `<= t` 已收盘的最近 `FormationBars` 个网格，仅在当轮 `Tradable` 且观测有效的品种中筛选；候选与并列得分严格按 `(score, Y符号, X符号, SID)` 升序打破并列，同输入重复运行逐位一致。
  - `"cointegration"`：对齐覆盖率与对数收益相关达标后，双向运行 `EngleGranger(..., intercept=true, ADFLags)` 与 `FitOU(Residuals)`，保留斜率合法、`TStatistic <= MaxADF` 且 `DiscreteHalfLife ∈ [MinHalfLife, MaxHalfLife]` 的方向（双向通过取 `TStatistic` 更小者），按 `TStatistic` 升序贪心选至多 `PairCount` 对（受 `MaxPerSymbol` 限制）。
  - `"distance"`：覆盖率达标且对数收益正相关，形成期首根共同有效价归一为 `1.0`，按归一化价格平方偏差和（按有效覆盖率折算到 `FormationBars`）升序贪心选取（方向取 OLS 斜率合法且 `|β-1|` 更小者）。
- **在线预热与换期交接（`HandoffMode`）**：
  - 首次满 `FormationBars` 前返回 `nil`（`pairs-not-ready`）；新入选配对用 `t` 之前的可见历史观测预热 `RollingSpread`，当轮即可交易；连任配对保留既有 `RollingSpread`/`BandTrader`/冻结 `β`/持仓。当期 0 对入选时附诊断 `rolling-pairs-empty-selection`（无退场仓位时输出显式空 `map[int32]float64{}`）。
  - `"graceful"`（默认）：未连任但仍持仓的旧配对进入只退不进池（保持冻结 `β` 与 `BandTrader` 直至 `exit`/`stop`/`maxhold` 平仓，平仓后移除且绝不再开仓）并占用槽位，新配对按排名使用剩余槽位（同品种对反向亦等待退场完成），任意时刻总开仓对数 `<= PairCount`、总敞口严格 `<= 1`。
  - `"immediate"`：换期当根直接平掉未连任持仓配对（`PairEpisode.Reason = "reselect"`），立即释放全部槽位给新配对。
- **PIT 缺数据与报告**：Weights 回测走 `pitReduceUniverse`——中途退市/缺数据的品种从当轮宇宙剔除，含该腿的持仓配对立即平仓（`leg_missing`），且自动从重选候选中排除，其余配对照常运行不跳过整轮；`Candidates` 中属 `UnavailableSymbols` 的品种自动跳过。`Result.Pairs` 按运行中曾入选的不同有向 `Pair{Y, X}` 汇总 `Trades`、`Wins`、`Episodes`、`PnL`、`Turnover`，与 `PairsGrossPnL`/`PairsNAVReturn`/`PairsResidual` 对账。

示例（YAML `pairs` 给候选池，Go 代码零品种字面量）：

```go
fstatarb.RegisterRollingPairs(runner.Default(), "rolling-coint", func(p *runner.Params) (fstatarb.RollingPairsSpec, error) {
    return fstatarb.RollingPairsSpec{
        FormationBars: p.Int("formation", 240),
        ReselectBars:  p.Int("reselect", 120),
        PairCount:     p.Int("pairCount", 5),
        MaxPerSymbol:  p.Int("maxPerSymbol", 2),
        Window:        p.Int("window", 120),
        DriftBand:     p.Float("driftBand", 0.02),
        WeightMode:    "inverse_vol",
        Band: stat.BandConfig{
            Entry: p.Float("entry", 2.0), Exit: p.Float("exit", 0.5),
            Stop: p.Float("stop", 4.0), MaxHold: p.Int("maxHold", 60),
        },
    }, p.Err()
})
```

### 2.9 多腿协整篮子策略：`fstatarb.RegisterBaskets`

声明式构建 2..12 腿协整篮子，占用定义名 `<name>` 与组合工厂名 `<name>-baskets-v1`（`BuildBasketsRegistration` 可在不写全局注册表的前提下构造 `Registration` 并单测）。

```go
type Registration struct {   // runner.Registration; 下列 builder 类型均为 `runner.*`
    Name, BuilderName string
    Definition        DefinitionBuilder
    Factory           PortfolioFactory
    Validator         PortfolioValidator
    Schema            defs.Schema   // 可选，声明 `params.<name>`；Install 以版本 "1" 注册定义
}
func (r Registration) Register() error   // 安装到 `runner.Default()`

type BasketDef struct {
    Name    string
    Symbols []string  // 2..12 个互异非空符号
    Weights []float64 // WeightMethod=="fixed" 时显式给定（自动按 Σ|w_i|=1 归一）
}
type BasketsSpec struct {
    Baskets              []BasketDef
    Field                string                // kline 字段，缺省 "close"
    Window               int                   // 滚动窗口 bar 数（johansen 须 >= d*(DifferenceLags+1)+3）
    WeightMethod         string                // ""（Weights 非空取 "fixed"，否则 "johansen"）、"fixed"、"johansen"、"multivariate_ols"
    UseRawPrice          bool                  // true 时在原始价格上拟合并按 beta_i*price_i 换算美元名义权重
    DifferenceLags       int                   // Johansen VECM 差分滞后阶数（>=0，缺省 0）
    RequireCointegration bool                  // true 时在 "johansen" 下要求 IsCointegrated(spec, Confidence) 才允许开新仓
    Confidence           float64               // Johansen 显著性置信水平 {0.90, 0.95, 0.99}，0 缺省 0.95
    MinHalfLife          float64               // 可选入场 FitOU DiscreteHalfLife 下限（>=0）
    MaxHalfLife          float64               // 可选入场 FitOU DiscreteHalfLife 上限（>=0，0 关闭）
    Band                 stat.BandConfig // 支持 "reversion" 与 "momentum"
    MaxHoldBars          int                   // Band.MaxHold==0 时的最大持仓 bar 数（>=0）
    DynamicWeights       bool                  // 默认 false（入场冻结单位权重并在窗口上评估冻结组合退出 z）；true 动态更新
    DriftBand            float64               // 持仓期单篮子 L1 漂移免调仓缓冲带（>=0）
    WeightMode           string                // ""/"equal" 或 "inverse_vol"（按单位名义无量纲波动率倒数注水分配）
    GrossPerBasket       float64               // 单篮子名义敞口比例；0 缺省 MaxGross/len(Baskets)
    MaxGross             float64               // 组合总敞口上限 (0,1]；0 缺省 1.0
}
func BuildBasketsRegistration(name string, spec BasketsSpec) (runner.Registration, error)
func BuildBasketsParamsRegistration(name string, build func(*runner.Params) (BasketsSpec, error)) (runner.Registration, error)
func RegisterBaskets(rg *runner.Registry, name string, spec BasketsSpec) error
func RegisterBasketsParams(rg *runner.Registry, name string, build func(*runner.Params) (BasketsSpec, error)) error
```

- `"johansen"` 取首协整向量 `CointegratingVectors[0]` 并固定符号使首个非零分量 `beta[0] > 0`；`"multivariate_ols"` 将第 0 腿对 `[1, leg_1..leg_{k-1}]` 中心化最小二乘回归（秩亏时启用微幅岭回归回退），系数取 `[+1, -b_1, ..., -b_{k-1}]`。
- 逐篮子多腿收益与换手写入 `Result.Pairs`，与 `PairsGrossPnL` / `PairsNAVReturn` / `PairsResidual` 对账一致；中途缺腿当轮以 `leg_missing` 平仓并暂停，`UnavailableSymbols` 整次优雅跳过。

### 2.10 截面 PCA / 基准残差 `s-score` 策略：`fstatarb.RegisterResidualStatArb`

在时点可投资池 `Universe.Investable` 上实现 Avellaneda & Lee (2010) 截面残差均值回归与严格美元中性 + 因子 Beta 中性组合构造，占用定义名 `<name>` 与组合工厂 `<name>-residual-statarb-v1`。

```go
type ResidualStatArbSpec struct {
    Field             string   // kline 字段，缺省 "close"
    FactorModel       string   // ""/"pca"（默认）或 "benchmarks"
    Benchmarks        []string // FactorModel=="benchmarks" 时的显式基准符号（1..16 个，如 BTC/ETH）
    NumFactors        int      // FactorModel=="pca" 提取主成分个数，0 缺省 3
    Window            int      // 滚动 1-bar 简单收益率回归窗口（>= max(6, 因子数+3)，需 Window+1 根价格）
    OUWindow          int      // 累计残差 FitOU 窗口；0 缺省 Window，范围 [4, Window]
    MinHalfLife       float64  // FitOU DiscreteHalfLife 入场下限（>=0）
    MaxHalfLife       float64  // FitOU DiscreteHalfLife 入场上限（>=0，0 不限）
    EntryS            float64  // 开仓阈值：s_i <= -EntryS 做多(+1)，s_i >= +EntryS 做空(-1)；0 缺省 1.25
    ExitLongS         float64  // 多头平仓阈值 s_i >= -ExitLongS；0 缺省 min(0.50, 0.5*EntryS)
    ExitShortS        float64  // 空头平仓阈值 s_i <= +ExitShortS；0 缺省 min(0.50, 0.5*EntryS)
    StopS             float64  // 止损阈值 |s_i| >= StopS（0 关闭，启用须 > EntryS）
    MaxHoldBars       int      // 最大持仓 bar 数（0 关闭）
    WeightMode        string   // ""/"equal"（±1 意愿）或 "inverse_vol"/"inverse_sigma"（±1/sigma_eq 意愿）
    TargetGross       float64  // 目标总名义敞口 (0,1]，0 缺省 1.0
    MaxWeightPerAsset float64  // 单币绝对权重上限 [0,1]（交替投影保持双中性，0 不限）
    DriftBand         float64  // 活跃仓位未变时的组合 L1 权重漂移缓冲带（>=0）
}
func BuildResidualStatArbRegistration(name string, spec ResidualStatArbSpec) (runner.Registration, error)
func BuildResidualStatArbParamsRegistration(name string, build func(*runner.Params) (ResidualStatArbSpec, error)) (runner.Registration, error)
func RegisterResidualStatArb(rg *runner.Registry, name string, spec ResidualStatArbSpec) error
func RegisterResidualStatArbParams(rg *runner.Registry, name string, build func(*runner.Params) (ResidualStatArbSpec, error)) error
```

- **信号生成**：`"pca"` 对标准化收益率运行 `stat.FitPCA` 构造特征组合收益率并逐币种 OLS 提取残差；`"benchmarks"` 对显式基准收益率做多元 OLS 提取残差。在 `OUWindow` 累计残差 `X_i` 上运行 `FitOU`，计算 `sigma_eq = InnovationStd / sqrt(1 - (1+Slope)^2)` 并去截面偏离均值得到中心化 `s_i = (X_{i,last} - m_eq_centered) / sigma_eq`。
- **双中性投影与 PIT**：经 `stat.FactorNeutralWeights`（活跃币种不足以张成约束核空间时自动引入基准或宇宙内可交易被动对冲腿）严格满足 `|Σ w_i| < 1e-9`（美元中性）与 `|B^T w| < 1e-9`（因子 Beta 中性）；品种离开 `Investable` 或缺失数据时当轮立即清零该腿并保持其余组合双中性。

## 3. 数值 API（`factor/stat`、`lab/chan`、`pkg/stats/risk`）

> 生产内核：`factor/stat`（配对、Johansen、Copula、PCA、随机森林）；协方差与组合分配：`pkg/stats/risk`。下列仅研究用的 AFML/Chan/期权/微观结构函数位于 `lab/afml`、`lab/chan`，生产包不可 import。

约定：观测按时间升序；矩阵行=观测、列=变量，列序拟合与预测一致。非有限输入、不可识别、维度不符、超预算均返回 error。

### 3.1 回归、价差模型与平稳性

```go
func MeanStd(values []float64, ddof int) (mean, std float64, err error)   // len<=ddof 报错；常数样本 std=0
type Regression struct { Intercept float64; Beta []float64; Residuals []float64; Rank int }
func Regress(y []float64, exposures [][]float64, intercept bool) (Regression, error)  // 秩亏/样本不足报错

type OU struct {
    Intercept, Slope, Equilibrium, InnovationStd float64
    LinearHalfLife, DiscreteHalfLife             float64  // 线性 -ln2/b；离散 -ln2/ln(1+b)
}
func FitOU(values []float64) (OU, error)  // Δx = a + b·x_{t-1}；len>=4；要求 -1<b<0 否则报错；Equilibrium=-a/b；InnovationStd ddof=2

type ADFSpec struct { Lags int; Intercept, Trend bool }
type ADFResult struct { DeltaCoefficient, StandardError, TStatistic float64; Samples, DegreesOfFreedom int }
func AugmentedDickeyFuller(values []float64, spec ADFSpec) (ADFResult, error)   // len >= Lags+4
func EngleGranger(y []float64, x [][]float64, intercept bool, lags int) (Regression, ADFResult, error)

type JohansenSpec struct { DifferenceLags int; Intercept, Trend bool }  // Trend 需 Intercept；滞后 0..128
type JohansenResult struct {
    Eigenvalues, Trace, MaximumEigenvalue []float64   // 特征值降序；Trace[r] 检验 H0: 秩<=r
    CointegratingVectors, AdjustmentVectors [][]float64 // [分量][资产]；beta'S_kk beta=I；首个最大载荷为正
    Samples, NuisanceRank int
}
func Johansen(levels [][]float64, spec JohansenSpec) (JohansenResult, error)   // 2<=资产<=64
func JohansenTraceCriticalValues(d int, spec JohansenSpec, confidence float64) ([]float64, error)
func JohansenMaxEigCriticalValues(d int, spec JohansenSpec, confidence float64) ([]float64, error)
func (j JohansenResult) TraceRank(criticalValues []float64) (int, error)       // 长度须等于 len(Trace)(=资产数)，值>0；顺序拒绝，首个不拒绝处停止
func (j JohansenResult) MaxEigRank(criticalValues []float64) (int, error)
func (j JohansenResult) CointegrationRank(spec JohansenSpec, confidence float64) (int, error)
func (j JohansenResult) IsCointegrated(spec JohansenSpec, confidence float64) (bool, error)
```

- **临界值（以代码为准）**：`AugmentedDickeyFuller`/`EngleGranger` 只返回 `TStatistic`（不含内置 ADF 临界值表或 p 值）；Johansen 提供匹配 `JohansenSpec{Intercept, Trend}` 三种确定性项与 `confidence ∈ {0.90, 0.95, 0.99}` 的 Osterwald-Lenum / MacKinnon-Haug-Michelis 渐近临界值（`m = d - r ≤ 12` 查精确表，`13..64` 用二次布朗矩渐近外推），经 `JohansenTraceCriticalValues`、`JohansenMaxEigCriticalValues`、`CointegrationRank` 与 `IsCointegrated` 调用。
- **EngleGranger**：`Regress(y,x,intercept)` 后对残差做 `ADFSpec{Lags: lags}`（**残差检验无截距、无趋势**）。统计量越负越倾向拒绝“无协整”，须与匹配确定性项/回归元个数的 Engle–Granger/MacKinnon 临界值比较。外部参考（**非代码提供**）：MacKinnon 渐近值，N=2 含常数项约 1%:-3.90、5%:-3.34、10%:-3.04；加趋势、更多回归元、有限样本均不同，应取响应面或自行模拟。
- **FitOU**：按 bar 计数用 `DiscreteHalfLife`。
- **Johansen** 特征向量须先按某一腿归一再做腿权重；`TraceRank` 临界值须对应相同滞后、确定性项、显著性水平。

### 3.2 在线滚动价差与统一价差估计器（`RegisterPairs` / `RegisterRollingPairs` 所用）

```go
type SpreadPoint struct {
    Alpha, Beta float64   // 当前窗口拟合: y = alpha + beta*x
    Residual    float64   // 当前残差（或 Kalman 更新前新息）
    Std         float64   // 窗口残差标准差（OLS/TLS ddof=2；ratio/return_diff ddof=1；kalman sqrt(Variance)）
    Z           float64   // Residual / Std
}
func NewRollingSpread(window int) (*RollingSpread, error)                    // window >= 3
func (r *RollingSpread) Window() int
func (r *RollingSpread) Observe(x, y float64) (SpreadPoint, bool)            // x 为 X 腿、y 为 Y 腿
func (r *RollingSpread) EvalWithBeta(x, y, frozenBeta float64) (float64, bool) // 固定斜率窗口残差 z（ddof=1），不修改状态

type SpreadModelConfig struct {
    Model       string       // ""/"log_ols"、"raw_ols"、"tls"、"kalman"、"ratio"、"return_diff"、"copula"
    Window      int          // >= 3
    KalmanDelta float64      // (0,1)，0 缺省 1e-4
    KalmanVe    float64      // >0，0 缺省 1e-3
    Copula      CopulaConfig // Model=="copula" 配置
}
type SpreadEstimate struct {
    SpreadPoint
    NotionalBeta      float64 // 目标组合美元名义对冲比（raw_ols 为 Beta*(priceX/priceY)；ratio/return_diff 为 1.0）
    ScaleStd          float64 // 无量纲波动尺度（供 WeightMode: "inverse_vol" 跨配对分配）
    CopulaProbYGivenX float64 // Model=="copula" 时 P(U<=u | V=v)，否则 NaN
    CopulaProbXGivenY float64 // Model=="copula" 时 P(V<=v | U=u)，否则 NaN
    CopulaTau         float64 // Model=="copula" 时滚动 Kendall τ，否则 NaN
    CopulaFamily      string  // Model=="copula" 时当期生效 Copula 族
}
func NewSpreadEstimator(cfg SpreadModelConfig) (*SpreadEstimator, error)
func (e *SpreadEstimator) ObserveLog(lx, ly float64) (SpreadEstimate, bool)
func (e *SpreadEstimator) EvalFrozenZ(lx, ly, frozenModelBeta float64) (float64, bool)
func (e *SpreadEstimator) WindowSeries(dst []float64) ([]float64, bool)

type CopulaFamily string // "auto"、"empirical"、"gaussian"、"clayton"、"gumbel"、"frank"
type CopulaConfig struct {
    Family    CopulaFamily // ""/"auto"（默认）、"empirical"、"gaussian"、"clayton"、"gumbel"、"frank"
    LowerProb float64      // 多价差入场阈值 (0,0.5)，0 缺省 0.05
    UpperProb float64      // 空价差入场阈值 (0.5,1)，0 缺省 0.95（或 1-LowerProb）
    ExitBand  float64      // 围绕 0.5 的退场半带宽 [0,0.5)，缺省 0（穿越 0.5 平仓）
    StopProb  float64      // 可选极端尾部止损概率 (0, min(LowerProb, 1-UpperProb))，0 关闭
}
func NewRollingCopula(window int, family CopulaFamily) (*RollingCopula, error)
func (r *RollingCopula) Observe(x, y float64) (CopulaPoint, bool)
func CopulaConditionalCDF(family CopulaFamily, param, u, v float64) (probUGivenV, probVGivenU float64, err error)
func EmpiricalCopulaConditionalCDF(uSample, vSample []float64, u, v float64) (probUGivenV, probVGivenU float64, err error)
func HurstExponent(values []float64) (float64, error)         // len >= 8，多滞后方差尺度广义 Hurst ∈ [0,1]
func WilderRSI(values []float64, period int) (float64, error) // period >= 2, len >= period+1，输出 [0,100]
```

`Observe` 返回 `ok=false`：窗口未满、输入非有限（样本被跳过）、x 窗口方差<=1e-12、残差 std<=1e-12；每次为当前窗口完整 OLS，对数价格下 β 为弹性。`EvalWithBeta` 在窗口已满且输入有限时，按窗口内 `r_i = y_i - frozenBeta*x_i` 的均值与标准差（`ddof=1`，`std<=1e-12` 时 `ok=false`）返回 `y - frozenBeta*x` 的 z-score，不改变环形缓冲区。

### 3.3 Kalman 滤波（随机游走 β 与截距）

`KalmanPair`/`KalmanObservation` 在 `factor/stat`；`KalmanLikelihood`、`KalmanFitSpec`、`KalmanNoiseFit`、`FitKalmanNoise` 在 `lab/chan`（仅研究，其中 `KalmanLikelihood` 的 `initial` 为 `stat.KalmanPair`）。

```go
type KalmanPair struct {
    Beta                                 [2]float64     // [斜率, 截距]
    Covariance                           [2][2]float64  // 须 PSD
    ProcessVariance, ObservationVariance float64        // ProcessVariance>=0 同时作用于斜率与截距的对角 Q；ObservationVariance>0
    ProcessCovariance                    [2][2]float64  // 非零时使用，与非零 ProcessVariance 互斥
}
type KalmanObservation struct {
    Prediction, Error, Variance float64  // 更新前预测、新息、新息方差 S
    PriorBeta, PosteriorBeta    [2]float64
}
func (k *KalmanPair) Observe(x, y float64) (KalmanObservation, error)       // 修改状态；按时间顺序调用
func KalmanLikelihood(x, y []float64, initial KalmanPair) (float64, error)  // 负对数似然
type KalmanFitSpec struct {
    Initial                       KalmanPair
    MaxEvaluations, MaxIterations int             // 缺省 4000 / 2000
    Runtime                       time.Duration   // 缺省 30s
    DiagonalProcessNoise          bool
}
type KalmanNoiseFit struct {
    Initial                                              KalmanPair  // 拟合后的 Q（写入 ProcessCovariance，ProcessVariance=0）与 R
    InitialNegativeLogLikelihood, NegativeLogLikelihood  float64
    Evaluations                                          int
    Status                                               string
    Converged                                            bool
}
func FitKalmanNoise(ctx context.Context, x, y []float64, spec KalmanFitSpec) (KalmanNoiseFit, error)
```

- `Observe`：随机游走状态，观测 `y = β·x + 截距`；标准化残差 `Error/sqrt(Variance)` 可替代滚动 z 交给 `BandTrader`。
- `FitKalmanNoise`：`len>=8`，Nelder–Mead 最大化似然，初始状态固定；初始 Q 须正定（`DiagonalProcessNoise` 时须对角）、`ObservationVariance>0`。预算耗尽或取消返回错误；`Converged` 要求无提前终止且最终负对数似然不高于初始（容差 1e-8）。

### 3.4 局部水平、EMA 与 AR

本节全部在 `lab/chan`（仅研究）。

```go
type LocalLevel struct{ Mean, Variance, ProcessVariance, ObservationVariance float64 }  // ObservationVariance>0
type LevelObservation struct{ Prediction, PredictionVariance, Innovation, Gain float64 }
func (k *LocalLevel) Observe(value float64) (LevelObservation, error)
type LocalLevelFitSpec struct { Initial LocalLevel; MaxEvaluations, MaxIterations int; Runtime time.Duration }  // 缺省 3000 / 2000 / 15s
type LocalLevelFit struct { Initial LocalLevel; NegativeLogLikelihood, InitialNegativeLogLikelihood float64; Evaluations int }
func FitLocalLevel(y []float64, s LocalLevelFitSpec) (LocalLevelFit, error)   // >=8 观测，初始 Q>0
func LocalLevelEffectiveEMA(q, r float64) (gain, period float64, err error)   // 稳态增益 2/(1+sqrt(1+4r/q))，period=2/gain-1
func LocalLevelForEMA(mean, period, r float64) (LocalLevel, error)            // period>1；令 Q/R=4/(N²-1)，每步用精确 EMA 增益
type ARModel struct{ Intercept float64; Coefficients []float64 }             // lag1 在前
func FitAR(values []float64, lags int) (ARModel, error)                     // 条件 OLS（非 ARMA MLE）；len>=2*lags+2
func (m ARModel) Forecast(history []float64) (float64, error)
```

稳态 EMA 增益只是渐近结论。

### 3.5 Vidyamurthy 滤波、滞后选择与成交核对

本节全部在 `lab/chan`（仅研究）。

```go
type SpreadObservation struct{ Prediction, PredictionVariance, Filtered, Variance, SlopeWeight float64 }
func NewLaggedSpreadFilter(lag int, processVariance, initialVariance, initialValue float64) (*LaggedSpreadFilter, error)       // lag 1..64；processVariance>=0；initialVariance>0
func NewSourceLaggedSpreadFilter(lag int, processVariance, initialVariance, initialValue float64) (*LaggedSpreadFilter, error) // lag>=3 用源书不相关近似
func (k *LaggedSpreadFilter) Observe(value, observationVariance float64) (SpreadObservation, error)                           // observationVariance>0
func SelectSpreadLag(values, observationVariances []float64, candidates []int, processVariance, initialVariance float64) (lag int, score float64, filter *LaggedSpreadFilter, err error)
func SelectSourceSpreadLag(values, observationVariances []float64, candidates []int, processVariance, initialVariance float64) (int, float64, *LaggedSpreadFilter, error)  // 用 Source 构造器，其余同上

type PairedFill struct{ Price, Quantity float64 }                  // 均须 >0
type PairedExecution struct {
    Pairs []FillPair                                               // FillPair{BidderIndex, TargetIndex int; TargetQuantity float64}
    MatchedTarget, BidderEquivalent, TargetTotal, AverageSpread float64
    AverageSatisfies, FullyPaired bool
}
func PairExecutions(bidder, target []PairedFill, ratio, cash, limit float64, putOn bool) (PairedExecution, error)
func CompareCommonFactors(a, b []float64, covariance [][]float64) (CommonFactorPair, error)
func InterpolateMonotoneTail(counts []float64) ([]float64, error)   // 非增非负；变化点间线性插值去平台
```

- `SelectSpreadLag`：`len(values)>=2`；以 `values[0]` 为初值，从第 2 个观测起累计 SSE（测量误差²+预测误差²）；候选顺序决定并列；返回的滤波器可继续在线使用。
- `PairExecutions` 是**成交后核验器**（不下单、不保证同时成交）：`ratio>0`；bidder 价格×ratio、数量÷ratio 换算成 target 单位；put-on 要求 `ratio*bidder+cash-target >= limit`，unwind 要求 `<= limit`；`AverageSpread` 为加权平均价差；按“卖价升序、买价降序”饱和配对。两侧各 ≤10000 笔、乘积 ≤1e6。
- `CompareCommonFactors`（Vidyamurthy ch6）：`a`、`b` 为两资产对 n 个公共因子的暴露向量，`covariance` 为 **n×n 因子协方差矩阵**（n=len(a)=len(b)，须对称半正定；**不是资产协方差，不含特有方差**）。返回 `CommonFactorPair{Correlation, AbsoluteCorrelation, GammaAB, GammaBA, ResidualVarianceAB, ResidualVarianceBA}`：aa=a'Σa、ab=a'Σb、bb=b'Σb；`Correlation=ab/√(aa·bb)`；`GammaAB=ab/bb`（B 对冲 A）、`GammaBA=ab/aa`；`ResidualVarianceAB=aa−ab²/bb`、`ResidualVarianceBA=bb−ab²/aa`（下限 0）；aa 或 bb<=0 报错。

### 3.6 阈值、持有期与正则化

本节全部在 `lab/chan`（仅研究）。

```go
func GaussianThreshold(sigma float64) (float64, error)  // 最大化 δ(1-Φ(δ/σ))，≈0.75179σ；sigma>0
func SmoothThresholdCounts(counts []float64, lambda float64) ([]float64, error)  // min ||c-z||² + λΣ(Δz)²
type ThresholdFit struct { Threshold, Objective float64; Counts, Smoothed []float64 }
func EmpiricalThreshold(spreads, grid []float64, lambda float64) (ThresholdFit, error)   // spreads 须已居中
type RegularizationChoice struct { Lambda float64; FitErrors, Smoothed []float64 }
func RegularizationHeel(counts, lambdas []float64) (RegularizationChoice, error)         // len(counts)>=2，len(lambdas)>=3 且严格递增为正
func CrossingDurations(spreads []float64) ([]int, error)            // 零点完整穿越间隔（观测数）
func DurationQuantile(durations []int, q float64) (float64, error)  // q∈[0,1]，线性插值，间隔须>0
type DurationPopulation struct { Lower, Median, Upper float64; Samples int }  // Samples=draws
func BootstrapDurations(intervals []int, draws int, seed uint64, lower, upper float64) (DurationPopulation, error)
```

- `GaussianThreshold` 不含成本与资金费；σ=1 约 0.7518，远低于常用 2；实际 Entry 须按成本重算（7.1）。
- `EmpiricalThreshold`：`Counts[i]` 为两侧超阈值计数平均，经 `SmoothThresholdCounts` 平滑后选 `threshold·z` 最大者（无正值时 `Threshold=grid[0]`）；`grid` 严格递增且非负。`RegularizationHeel` 在 λ 内部点选归一化曲率最大者，**无正曲率时返回 `lambdas[0]`**，调用方应检查。
- `CrossingDurations`：出现相反符号非零值才确认穿越（零值跳过），首尾删失区间不计。
- `BootstrapDurations`：`len(intervals)>=2`、值>0，重抽样估计总体分位数；`lower∈[0,0.5)`、`upper∈(0.5,1]`、`draws∈[2,1e6]`；假设 i.i.d.，序列相关时区间偏窄。

### 3.7 组合、因子与轮动

`FactorNeutralWeights`、`FitPCA`/`PCAModel` 在 `factor/stat`；`HierarchicalRiskParity`、`LongOnlyMinVariance` 在 `pkg/stats/risk`（另有 `EqualRiskContribution`、`EstimateCovariance`、`Optimize`）；`FitFactorAnalysis`、`VarimaxLoadings`、`WinnerMinusLoserReturn`、`Chan*` 在 `lab/chan`（仅研究）。

```go
type NeutralAllocation struct { Weights []float64; ConstraintRank int; Gross float64; Scaled, NoResidualAlpha bool }
func FactorNeutralWeights(alpha, variance []float64, exposures [][]float64, riskAversion, grossLimit float64) (NeutralAllocation, error)
```
最大化 `α'w − (risk/2)·w'Dw`，约束 `exposures'w=0`；`variance`=独特方差（>0）；`risk>0`；全 1 列即美元中性；`grossLimit>0` 时按比例缩放（保持中性，非精确 L1）。

```go
type PCAModel struct { Mean, Scale, Eigenvalues []float64; Loadings [][]float64 }  // Loadings[分量][特征]，特征值降序
func FitPCA(rows [][]float64, components int, standardize bool) (PCAModel, error)   // rows>=2，1<=components<=特征数
func (m PCAModel) Transform(values []float64) ([]float64, error)
func (m PCAModel) Residual(values []float64) ([]float64, error)
type FactorAnalysisConfig struct { Components, MaxIterations int; Tolerance, MinUniqueness float64; ZeroMean bool }  // MaxIterations∈[1,1e4]、Tolerance>0、MinUniqueness>0 均无缺省，必须给
type FactorAnalysisModel struct { Mean []float64; Loadings [][]float64; Uniqueness []float64; NegativeLogLikelihood float64; Iterations int; FloorActive bool }  // Loadings 行=资产
func FitFactorAnalysis(ctx context.Context, rows [][]float64, config FactorAnalysisConfig) (FactorAnalysisModel, error)  // 1<=Components<资产数<=256，rows>=Components+2
func (m FactorAnalysisModel) FactorScores(row []float64, posterior bool) (FactorScoreResult, error)   // Scores, Residuals
func VarimaxLoadings(rows [][]float64, kaiser bool, maxIterations int, tolerance float64) ([][]float64, error)   // rows 为载荷矩阵(资产×因子)，资产<=256，因子<=资产；旋转保持 LL'
func WinnerMinusLoserReturn(previous, current, lookback []float64) (float64, error)
func HierarchicalRiskParity(cov [][]float64) (HRPResult, error)   // pkg/stats/risk   // HRPResult{Weights []float64; Order []int}；边际方差>0，对称 PSD
func LongOnlyMinVariance(cov [][]float64, maxIterations int, tolerance float64) (MinVarianceResult, error)   // pkg/stats/risk; MinVarianceResult{Weights []float64; Variance, Lambda, KKTResidual float64; Iterations int}
func ChanLongOnlyFrontier(mean []float64, cov [][]float64) (ChanFrontierResult, error)   // 2..12 资产；21 个目标点；cov 须正定；结果含 Tangency、MinimumVariance 索引
func ChanInverseRiskWeights(risk []float64) ([]float64, error)
func ChanSignedTangency(mean []float64, cov [][]float64) ([]float64, error)
```
以上只输出数值，**不生成交易日程**，选择规则与调仓节奏由调用方给出。多资产组合可用 HRP/最小方差作权重基线，对冲腿 β 结构仍来自第 4 节流程。

### 3.8 不属于主线的模块

`lab/afml`：AFML 标签/CPCV/PBO（`CombinatorialSymmetricCV`）/夏普检验（`ProbabilisticSharpe`、`DeflatedSharpe`）、订单流与 PIN/VPIN、VID 风险定价；`lab/chan`：HMM（`FitBinaryHMM`）、GARCH/ARMA/ARIMA/VAR（`FitVAR`、`SelectVAR`、`FitARMA`、`FitARIMA`、`FitGARCH`）等；通常不需要，使用前核对函数注释。

## 4. 训练 → 冻结 → 信号 → 目标 → 成交证据

### 4.1 训练流程（离线，只用训练区间）

1. 训练对数价格：决策周期 `log(close)`，按 `EndAt <= TrainEnd` 与 `AvailableAt` 裁剪，两腿对齐，缺失整行删除，不前向填充。
2. 每个候选对以 Y/X 两种方向做 `EngleGranger`（截距显式），比较残差 ADF 统计量与 β 稳定性，由训练结果定方向。
3. `FitOU(残差)` 取 `DiscreteHalfLife`。Window 经验起点约 3–5 倍离散半衰期且不少于 30 bar——**纯经验法则，无源书/代码/测试依据**，须做敏感性检验。
4. 残差标准化为 z（训练均值/标准差），`EmpiricalThreshold`+`RegularizationHeel` 选 Entry；Exit/Stop 由调用方选（如 Entry 的 1/2 与 2 倍），满足 `Stop > Entry > Exit >= 0`。
5. `CrossingDurations`+`BootstrapDurations` 的分位数用于估 `MaxHold` 量级，非确定截止时间。
6. 成本门槛：按 7.1 确认 `(|Entry|-|Exit|)·σ/(1+|β|)` 覆盖往返成本，否则提高 Entry 或放弃。
7. 多腿篮子与截面残差：`Johansen` 配合 `IsCointegrated` / `CointegrationRank`；多腿篮子使用 `RegisterBaskets`（2.9），全市场残差回归使用 `RegisterResidualStatArb`（2.10）。

### 4.2 冻结产物

- **配对策略**：结果直接写 YAML `params`（`window/entry/exit/stop/maxHold/gross`）；训练记录（区间、数据版本、统计量、λ、候选）由调用方保存。
- **参数候选统计选择**：`research.SelectParameters(observations []ParameterObservation, spec ParameterSelectionSpec) (ParameterArtifact, error)`。
  - `ParameterObservation{SID, Group, Candidate, BeginAt, EndAt, AvailableAt, NetReturn}`（净收益，已扣成本）。
  - `ParameterSelectionSpec{TrainStart, TrainEnd, AvailableAt, MinIndependentSamples(>=2), PriorSamples(>=0), ConfidencePenalty(>=0), HACLag(>=0), ManifestID, AlgorithmVersion(均非空), Candidates map[string]map[string]float64}`；要求 `TrainStart>0`、`TrainEnd>=TrainStart`、`AvailableAt>=TrainEnd`。
  - `Score = Mean − ConfidencePenalty·SE`（HAC 标准误）；资产层按 `n/(n+PriorSamples)` 向组、全局收缩；非重叠 episode 计为独立样本。
  - **库内无运行时消费者**：`SelectParameters`/`ResolveParameters` 结果不会自动注入 `RegisterPairs` 参数，须调用方映射回 YAML/Go 代码。
- **非线性/回归模型**：`research.DefaultModels()`（或 `runner.Default().Models`）返回 `*research.Models`：`Models.Register(name, factory)` 先注册模型工厂，`Models.Fit(name, manifest string, features []string, params json.RawMessage, rows []TrainingSample, window TrainingWindow, availableAt int64) (ModelArtifact, Predictor, error)`（`availableAt >= window.FitAsOf`），`Models.Publish(dir, artifact)` 写不可变内容寻址文件，`Models.Load(path, asof)` 与 `Models.Restore(artifact, asof)` 恢复。`TrainingWindow{Start, End, FitAsOf, TestStart, TestEnd, EmbargoMS, MinSamples}`；`VisibleTrainingRows` 仅留 `DecisionTime∈[Start,End]`、`MatureAt/AvailableAt <= FitAsOf`、`LabelEnd < TestStart-EmbargoMS` 的样本并校验时序。

### 4.3 验收顺序

1. `go test ./factor/stat ./factor/research ./factor/runner ./execution` 与 `go vet`：只证明软件合同。
2. `banbot backtest --mode weights --config runtime.yml`：确认信号、目标、诊断码、持仓天数、β 符号、两腿名义比例；**须确认价格流使非空目标真正成交**（2.6）。
3. `banbot backtest --mode events --config runtime.yml`：加显式价格流（tick 或 1m）、成交模型与合约单位。
4. `banbot trade --dry-run --config runtime.yml`：检查可见性、诊断与订单前检查，无真实成交。
5. 实盘（第 6 节）须有场所级证据。

## 5. 执行：跨场所机会与模拟账本

### 5.1 机会估计（纯函数，`lab/chan`，包名 `chanlab`）

```go
type CrossVenueQuote struct {
    Venue, Asset, Currency                string
    Bid, Ask, BidSize, AskSize, FeeRate   float64
    AvailableCash, AvailableInventory     float64
    ObservedAtMS                          int64
}
type CrossVenueOpportunity struct {
    BuyVenue, SellVenue                               string
    Units, GrossProfit, Fees, TransferCost, NetProfit float64
}
func CrossVenueArbitrage(quotes []CrossVenueQuote, nowMS, maxAgeMS int64,
    units, transferRate, fixedTransferCost, minProfit float64) (CrossVenueOpportunity, bool, error)
```

- 2–1000 个报价；`nowMS>0`、`maxAgeMS>=0`、`units>0`；`transferRate∈[0,1)`、`fixedTransferCost>=0`、`minProfit>=0`；每个报价 `Venue/Asset/Currency` 非空、`0<ObservedAtMS<=nowMS`、`Bid>0`、`Ask>=Bid`、`FeeRate∈[0,1)`、尺寸/资金/库存 >=0，否则报错。
- 仅配对**不同场所、同 asset/currency、未过期**（`now-ObservedAtMS<=maxAgeMS`）的报价（不同 asset 跳过不报错）。
- 买入侧需 `AskSize>=units`、`AvailableCash >= units·Ask·(1+fee)`；卖出侧需 `BidSize>=units`、`AvailableInventory>=units`。
- `gross=units·(sellBid-buyAsk)`；`fees=units·(sellBid·feeS+buyAsk·feeB)`；`transfer=units·buyAsk·transferRate+fixedTransferCost`；返回净利润最高且 **严格大于** `minProfit` 的方向。
- 仅机会计算器：不保证原子结算、不含场所信用风险与 FX。

### 5.2 模拟账本（`execution/venue` 的 `CrossVenuePaper`，独立于单账户协调器）

```go
type CrossVenueBalance struct{ Venue, Asset, Currency string; Cash, Units decimal.Decimal }
type CrossVenueLevel struct{ Price, Units decimal.Decimal }
type CrossVenueBook struct {
    Venue, Asset, Currency        string
    AtMS, PublishedMS, ReceivedMS int64               // AtMS <= PublishedMS <= ReceivedMS <= now；now-AtMS <= MaxAgeMS
    Bids, Asks                    []CrossVenueLevel    // 各 1..1024 档、价格严格有序（买降卖升）、最优买价<=最优卖价
    FeeRate                       decimal.Decimal      // [0,1)
}
type CrossVenueRequest struct {
    ID                                        string   // 规范 ID
    Buy, Sell                                 CrossVenueBook
    Units, MinProfit, EstimatedRebalanceCash  decimal.Decimal   // Units>0；其余>=0
    NowMS, MaxAgeMS                           int64
}
type CrossVenueEstimate struct{ BuyNotional, SellNotional, BuyFee, SellFee, NetProfit decimal.Decimal }
type CrossVenueTransfer struct {
    ID, From, To                  string
    Units, Cash, UnitFee, CashFee decimal.Decimal
    AtMS, ArrivalMS               int64
    CompletedMS                   int64; Completed bool
}
func OpenCrossVenuePaper(absPath string, initial []CrossVenueBalance) (*CrossVenuePaper, error) // 绝对路径；2–1000 场所；SQLite；重开须创世余额一致
func (p *CrossVenuePaper) Close() error
func (p *CrossVenuePaper) Snapshot(ctx context.Context) (CrossVenueSnapshot, error)
func EstimateCrossVenue(r CrossVenueRequest) (CrossVenueEstimate, error)       // 只读，沿深度计算；NetProfit 已减 EstimatedRebalanceCash；深度不足返回 ErrCrossVenueDepth
func (p *CrossVenuePaper) Begin(ctx context.Context, r CrossVenueRequest) (CrossVenueTrade, error) // 只提交买腿，状态 "bought"
func (p *CrossVenuePaper) Exit(ctx context.Context, id string, book CrossVenueBook, now int64, unwind bool) (CrossVenueTrade, error)
func (p *CrossVenuePaper) StartTransfer(ctx context.Context, r CrossVenueTransfer) error
func (p *CrossVenuePaper) CompleteTransfer(ctx context.Context, id string, now int64) error
func (s CrossVenueSnapshot) Equity(mark decimal.Decimal) (decimal.Decimal, error)
```

- `Begin` 检查买入场所预置现金、卖出场所现货库存与扣除再平衡补贴后的净边际。
- `Exit(unwind=false)` 用调用方提供的可见 book 在卖出场所卖出，`complete`；`unwind=true` 用新鲜 bid book 在买入场所反向卖出库存，`unwound`。`book` 须属对应场所；相同参数重复调用幂等，冲突参数报错。
- 两腿非原子：买腿成交后卖腿失败不回滚，停在 `bought` 暴露状态，阻止新交易与转出直到完成或解除（转入完成仍可）；卖出可能亏损。
- 转账：转出立即扣减源账户现金/库存及费用（现金/币费用均在源端一次性扣除）；目标账户在 `ArrivalMS` 后经 `CompleteTransfer` 才入账；在途资产计入 `Equity` 但不能交易，已扣费用不计入权益；估算器的再平衡补贴不重复计费，实际转账决定已实现成本。
- 显示深度按场所与 `AtMS` 持久消耗；仅改 Published/Received 不补充，新观测时间才补充。
- 用 decimal，不推断场所 tick/lot/提现规则（由研究输入提供）；不建模网络延迟与队列；不代表实盘。日志上限 10 万笔成交/转账标识。

## 6. 实盘边界（配对策略）

通用实盘约束与 Hub/嵌入式模式细节见截面因子文档；配对相关：

| 项 | 回测 / paper | 实盘 |
| --- | --- | --- |
| 合约 | `linear_perpetual`/`linear_future`、`inverse_perpetual`/`inverse_future`（基础币结算）、`spot`（同所期现套利：`markets` 下另声明现货市场，现货腿只做多、零资金费）及 Events 纸面 cash 欧式期权 | 合约（线性或反向、永续或交割），以账户币种结算；现货/期权/实物交割拒绝；双向持仓账户须设 `position_mode: hedge`/`auto`（缺省 `oneway` 拒绝启动） |
| 做空 | 合约双向开仓 | 同左 |
| 资金费 | `explicit-zero` 或 `required-stream` | 缺省/`banexg`/`hub` 走 Hub 模式：策略侧接受 `explicit-zero` 与 `required-stream`（需 `funding_source`），须显式声明；`dry_run` Hub 强制 `explicit-zero`；**仅嵌入式 banexg 绑定（非 Hub）有永续时必须 `required-stream` 且有权威资金费现金能力** |
| 价格 | Events：tick 或 1m 流；spread 类成交模型需 bid/ask | 实时订阅，需启动对账 |
| 精度 | `QuantityStep/PriceTick/MinSteps/MinNotional` 来自规范化元数据，缺失则拒绝 | 同左 |
| 成交 | 无队列优先级/部分成交/网络失败；限价单等后续报价穿越 | 真实成交，不回退 paper |
| 两腿 | 同轮同时生成，账本逐笔处理 | 异步，一腿未成交产生对冲误差 |
| 已有持仓 | - | 须先账本归因与启动对账 |

`explicit-zero` 仅为显式零费简化，永续配对用它会低估资金费成本。配置开关或自定义 provider 名不能替代真实传输、元数据、账户快照、数据版本与资金费证据。

## 7. 风险、成本与回测→实盘数量关系

### 7.1 收益与成本近似

设每单位 z 对应残差对数 σ，单对毛收益近似：
- 完整均值回归（`|z|` 从 `|Entry|` 到 `|Exit|`）：`毛收益 ≈ G·σ·(|Entry|-|Exit|)/(1+|β|)`。
- 一次往返换手约 `2G`，成本约 `2G·c`（`c`=单边费率+滑点，按腿名义计）。
- 盈亏平衡：`σ·(|Entry|-|Exit|)/(1+|β|) > 2c`。

忽略 β 漂移、资金费、冲击成本、退出价差偏离与漂移再平衡成本（2.6）；仅作筛选。

### 7.2 风险要点

- **无组合级波动率目标**：`WeightMode: "inverse_vol"` 按各对 `1/Std` 做跨配对相对风险分配，但总名义预算 `TotalGross` 仍为固定比例，不会随市场整体波动率自动缩减总仓位。
- **止损=平仓而非保护**：`|z|>=Stop` 实现亏损并阻止再入场，不限单笔亏损。
- **无默认时间止损**：`MaxHold:0` 时不回归的价差一直占用敞口。
- **结构性断裂**（并购、退市、制度切换）：`RegisterRollingPairs` 通过周期性重选缓解协整慢性衰减，但交易期内的突发断裂仍依赖 `Stop`/`MaxHold`/PIT 退市平仓或外部失效检测。
- **再平衡成本**：见 2.6；Events 需单独核对。
- **容量**：`research.EstimateCapacityCost(spec CapacityCostSpec{FeeRate, SlippageRate, ImpactCoefficient, MaxParticipation}, tradedNotional, adv, volatility, heldNotional, fundingRate) (CapacityCost{Participation, Fee, Slippage, Impact, Funding, Total, Feasible}, error)`：`Impact = traded·coef·vol·√(traded/adv)`；`adv>0`，`MaxParticipation∈[0,1]`（0=不限）；仅为估计。
- **账户风险限额**：Gross、保证金限额为**结算币绝对金额**，非杠杆倍数；与策略 NAV 比例 `Gross` 不互替。
- **腿不平衡**：两腿按各自步长与最小量取整（推断），小名义时改变实际 β 对冲。

### 7.3 期权：能力边界

估值函数在 `lab/afml`（仅研究）：

```go
type EuropeanOptionSpec struct { Spot, Strike, Years, Volatility, Rate, DividendYield float64; Call bool }
type EuropeanOptionValue struct { Price, Delta, Gamma, Vega, Theta, Rho float64; GreeksValid bool }
func PriceEuropeanOption(s EuropeanOptionSpec) (EuropeanOptionValue, error)  // BSM 常数波动率；Vega/Rho 为单位波动率/利率；Theta 每年
func EuropeanImpliedVolatility(s EuropeanOptionSpec, price, tolerance, maxVolatility float64, maxIterations int) (float64, error)  // Years>0
func PutCallImpliedSpot(call, put, strike, years, rate, dividendYield float64) (float64, error)
func AmericanOptionPrice(s EuropeanOptionSpec, steps int) (float64, error)  // CRR 树，steps 1..5000，连续股息率，每节点提前行权
func AmericanImpliedVolatility(s EuropeanOptionSpec, premium, low, high float64, steps, iterations int, tolerance float64) (float64, error) // 0<low<high<=10，iterations<=1000，Years>0
type SurfaceOption struct { Strike, TenorDays, IV, OpenInterest float64; ExpiryMS int64; Call bool }
func OpenInterestWeightedIVSpread(quotes []SurfaceOption) (float64, error)
func VolatilitySmirk(spot float64, quotes []SurfaceOption) (float64, error)   // quotes<=10000
```

- 仅为估值/诊断工具（不含波动率微笑与离散股息），不代表能执行期权。
- 执行侧仅 paper Events 支持现金结算欧式期权：`Instrument.Valuation="cash_european_option"`，`Option{UnderlyingID, Right, Strike, ExpiryMS, UnderlyingStressMax}`；无提前行权、无实物交割。
- 到期结算由 `option_expiry_source` 提供：`SID` 为期权，`EventTime` 精确到期，`AvailableAt` 公布时间，`Values["fixing"]` 十进制字符串；超过 `UnderlyingStressMax` 被拒。
- 风险预留：多头=标记价值；空 put=`Strike×单位`；空 call=`max(StressMax-Strike,0)×单位`；不同行权价/到期不对消。
- Weights、实盘 `Trade`、Banexg 适配器均拒绝现金期权。

## 8. 示例

训练见 4.1（`EngleGranger` 的 x 为每行=[logX_i] 的 [][]float64）；`hedge.Beta/Intercept` 为静态结果，用于 `RegisterPairs` 需 2.7 自定义路径，其余参数可直接写 YAML。

```go
package pairs

import (
	"github.com/banbox/banbot/factor/runner"
	fstatarb "github.com/banbox/banbot/factor/strategies/statarb"
	"github.com/banbox/banbot/factor/stat"
)

func init() {
	if err := fstatarb.RegisterPairs(runner.Default(), "eth-btc", func(p *runner.Params) (fstatarb.PairsSpec, error) {
		return fstatarb.PairsSpec{
			Pairs:  []fstatarb.Pair{{Y: "ETH/USDT:USDT", X: "BTC/USDT:USDT"}},
			Field:  "close",
			Window: p.Int("window", 120),
			Band: stat.BandConfig{
				Entry:   p.Float("entry", 2),
				Exit:    p.Float("exit", 0.5),
				Stop:    p.Float("stop", 4),
				MaxHold: p.Int("maxHold", 0),
			},
			Gross: p.Float("gross", 0),
		}, p.Err()
	}); err != nil {
		panic(err)
	}
}
```

YAML 同 2.5，另加 `prices: {source: tick, timeframe: event, field: price}`（2.6）。
拒绝拼错参数：build 返回前加 `if u := p.Unused(); len(u) > 0 { return fstatarb.PairsSpec{}, fmt.Errorf("unused params: %v", u) }`。

## 9. 仍不确定（未实测）

- Events 是否漂移再平衡成交；仅提高 `expiry_ms` 的成交行为；`pair-input-missing` 的真实触发场景。
- 实盘、期权、冷历史、banexg 适配器仅据源码；Patch 对配对的危害为代码确认，未端到端跑。
- Window=3–5 倍半衰期为经验法则；MacKinnon 数值来自记忆，须对照权威表。
