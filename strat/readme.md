# 策略定义与注册

当前时序策略使用 `TradeStrat`（`Spec` 声明式配置 + `Handlers` 回调）、`StratJob` 和实例 `engine.State`；策略作者面只有 `TradeStrat`/`StratJob` 的 SDK 方法与 `strat/kit`，`State`、注册表、轮换与批量池在子包 `strat/engine`，逐 bar 的少数引擎入口在 `engine.Of(job).Eng()`（内核由 `internal/strathooks.Token` 守卫）；`StratJob` 的作者方法为顶层 `Enter/Exit/Data/Position` 等 12 个加 `Orders()/Feeds()/Facts()/Wallet()` 四个分面（见 [doc/project/04](../doc/project/04_strategy_runtime.md)「策略 SDK 与引擎边界」），完整示例见 `strat/examples`，因子/截面使用 `factor/runner` 的 Go definition 或启动编译的 expressions。Go 策略需要编入当前可执行程序；表达式不要求同名 Go definition。两引擎原始数据保留 `DataSeries.Values` 的类型/NULL，自定义字段不收窄为 OHLCV。

见[自定义策略](../bandoc/zh-CN/guide/strat_custom.md)、[因子指南](../bandoc/zh-CN/guide/factor.md)。
