# core-determinism 确定性结果比对

## 完成项

- 在现有产物上定义版本 1 的只读投影。时序回测比对 `detail.json` 和 `orders.csv`，支持 `--separate` 的全部子报告。统一回测比对完成版 `run.json` 及 NAV、接受执行账本事件。对象、订单和无序汇总固定排序，精确比较产物中已保存的十进制数值，保留模拟时间与缺失、空值的区别。
- `banbot tool compare-backtests LEFT_DIR RIGHT_DIR` 输出单行 JSON。退出码 `0` 表示一致，`1` 表示有差异并附首个 JSON Pointer 和两侧值，`2` 表示报告无法比较或参数缺失。
- 开发 API 和只读 MCP 工具均为 `compare_backtest_results`，按两个已完成任务的 ID 读取。回测对比页选中两个已完成的任务后可点击「两次运行是否一致」。原有指标和输入对比继续使用原接口。

## 改动文件

| 范围 | 文件 |
| --- | --- |
| 投影和差异 | `opt/repro/{artifacts,compare,compare_test}.go` |
| 命令及退出码 | `entry/{backtest_compare,backtest_compare_test,common,main}.go` |
| HTTP 和 MCP | `web/dev/{bt_determinism,bt_determinism_test,bt_ext,mcp_research_tasks}.go` |
| 前端 | `web/ui/src/routes/(dev)/backtest/compare/+page.svelte`、`web/ui/src/lib/backtest/{api.ts,comparison.ts,comparison.test.mjs}`、`web/ui/messages/{en-US,zh-CN}.json` |
| 文档 | `doc/project/08_entry_opt_web_rpc.md` 和本文件 |

依赖仓库 `banta`、`banexg` 无本任务变更。`go.mod`、报告写入、策略、撮合、存储和版本常量均无改动。

## 测试与前后对比

- `TMPDIR=/private/tmp go build ./...`、`TMPDIR=/private/tmp go vet ./opt/... ./entry ./web/dev ./web/mcp` 通过。
- `TMPDIR=/private/tmp go test ./opt/... ./web/dev ./web/mcp ./web/base ./entry ./biz ./data ./strat -count=1 -timeout=120s` 通过。覆盖投影字节、排序与数值精度、JSON Pointer 转义、缺失和非法产物、CLI 的三个退出码、HTTP/MCP 任务状态和报告根目录约束。
- `web/ui` 的 `npm run build` 通过，使用本 worktree 中的依赖副本。比较与研究模块的 Node 测试共 8 项通过。
- 三个版本执行同一真实 `backtest` CLI 因子归档夹具各 7 次。夹具沿用 `factorYAMLFixture` 的四标的、八个决策点及 weights 执行，显式关闭标签评价以完整收尾。每次均接受 6 个目标。原始 `run.json` 与 `events.jsonl` 各 21 份逐字节一致。候选 CLI 比对两份基线报告均可读取。
- 单标的、单策略时序回放复用 `biz/bt_baseline_test.go`，用同一 Go overlay 导出结果。每次 4,040 根 bar、101 笔订单、21 行权益输出。三个版本各 7 次的订单与权益输出逐字节一致，后续复测的 27 个批次也一致。六标的大夹具在基线同提交多次运行中已有订单浮点末位差异，继续通过仓库原有带容差的黄金结果测试。

| 固定夹具原始产物 | SHA-256 |
| --- | --- |
| 因子 `run.json` | `d90dc6ad085e62fb68db2d575d3cc855e7872a735a0862b4a41ef6797fd98f91` |
| 因子 `events.jsonl` | `016d8921604a526a664e896ad8d2e61d5d83ab3d40ba925c5129f99ba6624241` |
| 时序夹具 `orders.txt` | `fa45897b353c4598996896ccdd731b75c57ccc7147d4593b2d19f01be3f09b06` |
| 时序夹具 `equity.txt` | `2fd3766ae9b469f94d4e67c28936c90a770e874daab0e5ae3ef766dd82e84102` |

## 性能

在本机 Darwin arm64（Apple M6，Go 1.27.3）用 `GOMAXPROCS=2` 串行执行。实现前测两份基线的 `BenchmarkBacktestBaseline` 各 10 个样本，日志级别为 fatal。实现后用同口径交错跑三份二进制各 10 个样本，`-benchmem -benchtime=400ms`，下表采用自写中位数统计。两轮的基线耗时中位数分别为 300.57 / 296.01 ms 以及 288.68 / 285.25 ms。

| 默认路径指标 | 基线 `d3fda2b` | 起点 `4c1ec18` | 改后 | 相对基线 / 起点 | 结论 |
| --- | ---: | ---: | ---: | ---: | --- |
| 六标的引擎 ms/op | 288.68 | 285.25 | 295.02 | +2.20% / +3.43% | 达标 |
| 六标的 bar/s（22,352 bars/op） | 77,428 | 78,360 | 75,764 | −2.15% / −3.31% | 达标 |
| 六标的 B/op | 216,844,526 | 217,553,824 | 217,553,780 | +0.33% / ≈0% | 达标 |
| 六标的 allocs/op | 3,179,464 | 3,179,466 | 3,179,466 | ≈0% / 0% | 达标 |
| 单标的回放墙钟 s/批 | 0.25 | 0.26 | 0.26 | +4.00% / 0% | 达标 |
| 单标的回放用户 CPU s/批 | 0.27 | 0.27 | 0.27 | 0% / 0% | 达标 |
| 单标的峰值 RSS，字节 | 37,748,736 | 37,584,896 | 37,519,360 | −0.61% / −0.17% | 达标 |
| 因子 CLI 墙钟 s/次 | 0.05 | 0.05 | 0.05 | 0% / 0% | 达标 |
| 因子 CLI 用户 CPU s/次 | 0.01 | 0.01 | 0.01 | 0% / 0% | 计时分辨率内达标 |
| 因子 CLI 峰值 RSS，字节 | 38,092,800 | 39,485,440 | 39,534,592 | +3.78% / +0.12% | 达标 |

单标的首次 7 轮的单次墙钟中位数为 0.02 / 0.02 / 0.03 秒，受 `/usr/bin/time -lp` 的 10 ms 分辨率与其它会话负载影响。起点和候选的 `biz.test` SHA-256 相同。复测轮换三版本执行顺序，每版 9 批，每批 19 次，墙钟最小值均为 0.22 秒，用户 CPU 最小值均为 0.25 秒。因子 CLI 的 7 轮墙钟最小值均为 0.04 秒。六标的基准的候选最小值为 263.03 ms，两份基线分别为 268.39 与 277.52 ms。

比较只在明确的命令或请求中执行。回测、实盘行情和下单路径没有调用比较或采集逻辑。未在外部交易所执行实时下单压测，实盘热路径无新增代码的结论来自提交范围及调用路径检查。

显式比较两个各有 2,048 笔订单的相同报告时，`BenchmarkCompare -benchmem -count=10` 的中位数为 12.77 ms、11,211,076 B/op、260,312 allocs/op。工作包含读取、解析、十进制规范化、排序和全量相等检查。默认路径无此比较开销。

## 未完成与风险

- v1 比较已保存的结果。时序 CSV 的已有精度和无时区时间文本是输入边界。多机复验需使用相同的显式 `display_timezone`（如 `UTC`），统一报告需使用同一归档与 SID 映射。投影使用精确数值，能报告引擎原有的浮点末位差异。
- 比对缺少必要产物、未完成的统一报告以及超过文件或事件大小限制的报告时返回错误。v1 每个输入文件限 64 MiB，单条事件限 4 MiB。
- 统一报告的逐时 NAV 与已接受账本事件按顺序比较。诊断面板、研究评价事件和未落盘的逐笔成交历史不在投影内。
